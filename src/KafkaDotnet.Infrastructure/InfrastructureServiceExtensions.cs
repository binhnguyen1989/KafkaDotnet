using Confluent.SchemaRegistry;
using KafkaDotnet.Infrastructure.Kafka.Topics;
using KafkaDotnet.Domain.Orders.Repositories;
using KafkaDotnet.Domain.Payments.Repositories;
using KafkaDotnet.Infrastructure.Payment;
using KafkaDotnet.Infrastructure.BackgroundJobs;
using KafkaDotnet.Infrastructure.Idempotency;
using KafkaDotnet.Infrastructure.Kafka.Consumer;
using KafkaDotnet.Infrastructure.Kafka.Metrics;
using KafkaDotnet.Infrastructure.Kafka.Outbox;
using KafkaDotnet.Infrastructure.Kafka.Producer;
using KafkaDotnet.Infrastructure.Persistence;
using KafkaDotnet.Infrastructure.Persistence.Repositories;
using KafkaDotnet.SharedKernel.Abstractions;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Npgsql;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using StackExchange.Redis;

namespace KafkaDotnet.Infrastructure;

public static class InfrastructureServiceExtensions
{
    public static IServiceCollection AddInfrastructure(
        this IServiceCollection services,
        IConfiguration config,
        string serviceName)
    {
        // ── EF Core ───────────────────────────────────────────────────────────
        services.AddDbContext<AppDbContext>(opts =>
            opts.UseNpgsql(
                config.GetConnectionString("Postgres"),
                npgsql => npgsql.EnableRetryOnFailure(3)));

        // ── Dapper ────────────────────────────────────────────────────────────
        services.AddSingleton<NpgsqlDataSource>(_ =>
            NpgsqlDataSource.Create(config.GetConnectionString("Postgres")!));

        services.AddScoped<System.Data.IDbConnection>(sp =>
            sp.GetRequiredService<NpgsqlDataSource>().OpenConnection());

        // ── Redis ─────────────────────────────────────────────────────────────
        services.AddSingleton<IConnectionMultiplexer>(_ =>
            ConnectionMultiplexer.Connect(config.GetConnectionString("Redis")!));

        // ── Kafka options ─────────────────────────────────────────────────────
        services.Configure<KafkaOptions>(config.GetSection("Kafka"));

        // ── Partition migration state (Redis-backed, pod-restart safe) ──────────
        services.AddSingleton<PartitionMigrationState>();

        // ── Partition migration orchestrator ───────────────────────────────────
        // Monitors topics for partition count drift and orchestrates
        // DualWrite → Draining → Complete migration phases automatically.
        services.AddHostedService<PartitionMigrationService>();

        // ── Topic options + initializer ───────────────────────────────────
        // TopicInitializer runs BEFORE any producer — ensures partition count is
        // set correctly. Auto-create would silently create 1-partition topics.
        services.Configure<TopicOptions>(config.GetSection("Kafka:TopicConfig"));
        services.AddHostedService<KafkaTopicInitializer>();

        // ── Schema Registry client (singleton — thread-safe, internally cached) ─
        // CachedSchemaRegistryClient caches schema lookups in memory.
        // Network call happens only once per schema id — subsequent calls are local.
        services.AddSingleton<ISchemaRegistryClient>(sp =>
        {
            var opts = config.GetSection("Kafka").Get<KafkaOptions>()!;

            var srConfig = new SchemaRegistryConfig
            {
                Url = opts.SchemaRegistryUrl,
                // Value strategy controls the subject name format — must match
                // the SubjectNameStrategy used by producers and register-schemas.sh
                ValueSubjectNameStrategy = opts.SubjectNameStrategy switch
                {
                    "Record"      => SubjectNameStrategy.Record,
                    "TopicRecord" => SubjectNameStrategy.TopicRecord,
                    _             => SubjectNameStrategy.Topic
                }
            };

            // Optional: basic auth for secured Schema Registry (Confluent Cloud, etc.)
            if (!string.IsNullOrEmpty(opts.SchemaRegistryUsername))
            {
                srConfig.BasicAuthUserInfo =
                    $"{opts.SchemaRegistryUsername}:{opts.SchemaRegistryPassword}";
                srConfig.BasicAuthCredentialsSource =
                    AuthCredentialsSource.UserInfo;
            }

            return new CachedSchemaRegistryClient(srConfig);
        });

        // ── Kafka producer with Schema Registry ───────────────────────────────
        services.AddSingleton<IKafkaProducer, SchemaRegistryProducer>();

        // ── Kafka metrics ─────────────────────────────────────────────────────
        services.AddSingleton<KafkaMetrics>();

        // ── Idempotency (keyed) ───────────────────────────────────────────────
        services.AddKeyedScoped<IIdempotencyService, DbIdempotencyService>("db");
        services.AddKeyedScoped<IIdempotencyService, RedisIdempotencyService>("redis");

        // ── Outbox ────────────────────────────────────────────────────────────
        services.AddScoped<IOutboxWriter, OutboxWriter>();
        services.AddHostedService<OutboxRelayService>();

        // ── Maintenance jobs ──────────────────────────────────────────────────
        services.AddHostedService<ProcessedMessageCleanupService>();

        // ── Repositories ──────────────────────────────────────────────────────
        services.AddScoped<IOrderRepository, OrderRepository>();
        services.AddScoped<IPaymentRepository, PaymentRepository>();

        // ── Payment gateway (override in each service's Program.cs) ───────────
        // Registered as singleton here as a fallback stub.
        // PaymentService.Program.cs overrides with the real gateway.
        services.TryAddSingleton<IPaymentGateway, StubPaymentGateway>();

        // ── Health checks ─────────────────────────────────────────────────────
        services.AddHealthChecks()
            .AddNpgsql(config.GetConnectionString("Postgres")!, name: "postgres", tags: ["ready"])
            .AddRedis(config.GetConnectionString("Redis")!,     name: "redis",    tags: ["ready"])
            .AddSchemaRegistry(config.GetSection("Kafka")["SchemaRegistryUrl"]!, tags: ["ready"]);

        // ── OpenTelemetry → Prometheus ────────────────────────────────────────
        services.AddOpenTelemetry()
            .WithMetrics(metrics => metrics
                .SetResourceBuilder(ResourceBuilder.CreateDefault().AddService(serviceName))
                .AddAspNetCoreInstrumentation()
                .AddRuntimeInstrumentation()
                .AddMeter("KafkaDotnet.Kafka")
                .AddMeter("KafkaDotnet.Outbox")
                .AddPrometheusExporter());

        return services;
    }
}

// ── Schema Registry health check ──────────────────────────────────────────────
// Confluent's SDK doesn't ship a built-in IHealthCheck.
// This lightweight check calls GET /subjects (returns empty list) to verify connectivity.

internal sealed class SchemaRegistryHealthCheck(string url) : IHealthCheck
{
    private static readonly HttpClient Http = new() { Timeout = TimeSpan.FromSeconds(5) };

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context, CancellationToken ct = default)
    {
        try
        {
            var response = await Http.GetAsync($"{url.TrimEnd('/')}/subjects", ct);
            return response.IsSuccessStatusCode
                ? HealthCheckResult.Healthy("Schema Registry reachable")
                : HealthCheckResult.Degraded($"Schema Registry returned {(int)response.StatusCode}");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("Schema Registry unreachable", ex);
        }
    }
}

internal static class SchemaRegistryHealthCheckExtensions
{
    public static IHealthChecksBuilder AddSchemaRegistry(
        this IHealthChecksBuilder builder,
        string url,
        string name = "schema-registry",
        IEnumerable<string>? tags = null) =>
        builder.Add(new HealthCheckRegistration(
            name,
            _ => new SchemaRegistryHealthCheck(url),
            failureStatus: HealthStatus.Degraded,
            tags: tags));
}
