using KafkaDotnet.Infrastructure;
using KafkaDotnet.NotificationService.Channels;
using KafkaDotnet.NotificationService.Consumers;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();

// ── Infrastructure (Kafka, Redis, health checks, OTel) ────────────────────────
builder.Services.AddInfrastructure(builder.Configuration, "notification-service");

// ── Notification channel — swap with real email/SMS provider in production ────
// Prod: builder.Services.AddSingleton<INotificationChannel, SendGridChannel>();
// Staging: builder.Services.AddSingleton<INotificationChannel, SendGridChannel>();
// Dev: uses LoggingNotificationChannel (logs to console — no emails sent)
builder.Services.AddSingleton<INotificationChannel, LoggingNotificationChannel>();

// ── Kafka consumers ───────────────────────────────────────────────────────────
// These are the missing consumers that caused "delays in billing notifications"
builder.Services.AddHostedService<OrderConfirmedNotificationConsumer>();
builder.Services.AddHostedService<PaymentCapturedNotificationConsumer>();
builder.Services.AddHostedService<OrderCancelledNotificationConsumer>();

// ── Exception handling ────────────────────────────────────────────────────────
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<NotificationExceptionHandler>();

var app = builder.Build();

app.UseExceptionHandler();
app.MapControllers();
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapHealthChecks("/health/live",  new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = _ => true });

app.Run();

// ── Exception handler ──────────────────────────────────────────────────────────
public sealed class NotificationExceptionHandler(ILogger<NotificationExceptionHandler> logger)
    : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext ctx, Exception ex, CancellationToken ct)
    {
        logger.LogError(ex, "Unhandled exception in NotificationService");
        ctx.Response.StatusCode = 500;
        await ctx.Response.WriteAsJsonAsync(new { title = "Internal server error" }, ct);
        return true;
    }
}
