using KafkaDotnet.OrderService.Features.Orders.Consumers;
using FluentValidation;
using KafkaDotnet.Infrastructure;
using KafkaDotnet.OrderService.Features.Orders.Commands;
using KafkaDotnet.OrderService.Features.Orders.Consumers;
using MediatR;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using System.Text.Json;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddOpenApi();

// ── MediatR — scan this assembly for all handlers ─────────────────────────────
builder.Services.AddMediatR(cfg =>
    cfg.RegisterServicesFromAssembly(typeof(CreateOrderHandler).Assembly));

// ── FluentValidation ──────────────────────────────────────────────────────────
builder.Services.AddValidatorsFromAssemblyContaining<CreateOrderValidator>();
builder.Services.AddTransient(typeof(IPipelineBehavior<,>), typeof(ValidationPipelineBehavior<,>));

// ── Infrastructure (EF, Dapper, Redis, Kafka, health checks, OTel) ────────────
builder.Services.AddInfrastructure(builder.Configuration, "order-service");

// ── Kafka consumers ───────────────────────────────────────────────────────────
builder.Services.AddHostedService<InventoryReservationFailedConsumer>();
builder.Services.AddHostedService<PaymentCapturedConsumer>();
builder.Services.AddHostedService<PaymentFailedConsumer>();
builder.Services.AddHostedService<PaymentAuthorisedConsumer>();
builder.Services.AddHostedService<PaymentFailedConsumer>();

// ── Global exception handler ──────────────────────────────────────────────────
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<GlobalExceptionHandler>();

var app = builder.Build();

app.UseExceptionHandler();

if (app.Environment.IsDevelopment())
    app.MapOpenApi();

app.MapControllers();
app.MapPrometheusScrapingEndpoint("/metrics");

app.MapHealthChecks("/health/live",  new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = _ => true });

app.Run();

// ── Validation pipeline behaviour ─────────────────────────────────────────────

public sealed class ValidationPipelineBehavior<TRequest, TResponse>(
    IEnumerable<IValidator<TRequest>> validators
) : IPipelineBehavior<TRequest, TResponse>
    where TRequest : notnull
{
    public async Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
    {
        if (!validators.Any()) return await next();

        var ctx      = new ValidationContext<TRequest>(request);
        var results  = await Task.WhenAll(validators.Select(v => v.ValidateAsync(ctx, ct)));
        var failures = results.SelectMany(r => r.Errors).Where(f => f is not null).ToList();

        if (failures.Count != 0) throw new ValidationException(failures);

        return await next();
    }
}

// ── Global exception handler ──────────────────────────────────────────────────

public sealed class GlobalExceptionHandler(ILogger<GlobalExceptionHandler> logger)
    : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(
        HttpContext ctx, Exception ex, CancellationToken ct)
    {
        logger.LogError(ex, "Unhandled exception: {Message}", ex.Message);

        ctx.Response.StatusCode  = ex is ValidationException ? 400 : 500;
        ctx.Response.ContentType = "application/problem+json";

        var problem = new
        {
            title  = ex is ValidationException ve
                        ? "Validation failed"
                        : "An unexpected error occurred",
            status = ctx.Response.StatusCode,
            errors = ex is ValidationException ve2
                        ? ve2.Errors.Select(e => e.ErrorMessage)
                        : null
        };

        await ctx.Response.WriteAsync(JsonSerializer.Serialize(problem), ct);
        return true;
    }
}
