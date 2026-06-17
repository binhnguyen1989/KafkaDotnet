using KafkaDotnet.Infrastructure;
using KafkaDotnet.NotificationService.Consumers;
using KafkaDotnet.NotificationService.Features.Notifications;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();

// ── Infrastructure (Kafka, Redis, OTel, health checks) ────────────────────────
builder.Services.AddInfrastructure(builder.Configuration, "notification-service");

// ── Notification sender ────────────────────────────────────────────────────────
builder.Services.Configure<NotificationOptions>(builder.Configuration.GetSection("Notifications"));
builder.Services.AddSingleton<INotificationSender, SmtpNotificationSender>();

// ── Kafka consumers ────────────────────────────────────────────────────────────
builder.Services.AddHostedService<OrderConfirmedNotificationConsumer>();
builder.Services.AddHostedService<PaymentCapturedNotificationConsumer>();
builder.Services.AddHostedService<OrderCancelledNotificationConsumer>();

// ── Exception handling ─────────────────────────────────────────────────────────
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<DefaultExceptionHandler>();

var app = builder.Build();
app.UseExceptionHandler();
app.MapControllers();
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapHealthChecks("/health/live",  new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = _ => true });

app.Run();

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
