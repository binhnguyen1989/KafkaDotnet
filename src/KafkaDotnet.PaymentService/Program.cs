using KafkaDotnet.PaymentService.BackgroundJobs;
using FluentValidation;
using KafkaDotnet.Domain.Payments.Repositories;
using KafkaDotnet.Infrastructure;
using KafkaDotnet.Infrastructure.Payment;
using KafkaDotnet.Infrastructure.Persistence.Repositories;
using KafkaDotnet.PaymentService.Consumers;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();

// ── Infrastructure (EF, Dapper, Redis, Kafka, health checks, OTel) ────────────
builder.Services.AddInfrastructure(builder.Configuration, "payment-service");

// ── MediatR — scan this assembly for payment command handlers ──────────────────
builder.Services.AddMediatR(cfg =>
    cfg.RegisterServicesFromAssembly(typeof(Program).Assembly));

// ── Payment gateway — swap StubPaymentGateway with real impl in production ────
builder.Services.AddSingleton<IPaymentGateway, StubPaymentGateway>();

// ── Repositories ──────────────────────────────────────────────────────────────
builder.Services.AddScoped<IPaymentRepository, PaymentRepository>();

// ── FluentValidation ──────────────────────────────────────────────────────────
builder.Services.AddValidatorsFromAssemblyContaining<Program>();

// ── Payment capture worker (decoupled from consumer thread) ──────────────────
builder.Services.AddHostedService<PaymentCaptureWorker>();

// ── Kafka consumers ───────────────────────────────────────────────────────────
builder.Services.AddHostedService<InventoryReservedConsumer>();
builder.Services.AddHostedService<OrderCancelledConsumer>();

// ── Exception handling ────────────────────────────────────────────────────────
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<PaymentExceptionHandler>();

var app = builder.Build();

app.UseExceptionHandler();
app.MapControllers();
app.MapPrometheusScrapingEndpoint("/metrics");
app.MapHealthChecks("/health/live",  new HealthCheckOptions { Predicate = _ => false });
app.MapHealthChecks("/health/ready", new HealthCheckOptions { Predicate = _ => true });

app.Run();

// ── Exception handler ──────────────────────────────────────────────────────────

public sealed class PaymentExceptionHandler(ILogger<PaymentExceptionHandler> logger) : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext ctx, Exception ex, CancellationToken ct)
    {
        logger.LogError(ex, "Unhandled exception in PaymentService");
        ctx.Response.StatusCode = 500;
        await ctx.Response.WriteAsJsonAsync(new { title = "Internal server error" }, ct);
        return true;
    }
}
