using KafkaDotnet.Infrastructure;
using KafkaDotnet.InventoryService.Consumers;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddInfrastructure(builder.Configuration, "inventory-service");

// ── Kafka consumers ───────────────────────────────────────────────────────────
builder.Services.AddHostedService<OrderCreatedConsumer>();
builder.Services.AddHostedService<PaymentFailedInventoryReleaseConsumer>();

// ── Global exception handler ──────────────────────────────────────────────────
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<DefaultExceptionHandler>();

var app = builder.Build();

app.UseExceptionHandler();
app.MapControllers();
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapHealthChecks("/health/live",  new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = _ => true });

app.Run();

// ── Minimal fallback exception handler ───────────────────────────────────────

public sealed class DefaultExceptionHandler(ILogger<DefaultExceptionHandler> logger) : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext ctx, Exception ex, CancellationToken ct)
    {
        logger.LogError(ex, "Unhandled exception");
        ctx.Response.StatusCode = 500;
        await ctx.Response.WriteAsJsonAsync(new { title = "Internal server error" }, ct);
        return true;
    }
}
