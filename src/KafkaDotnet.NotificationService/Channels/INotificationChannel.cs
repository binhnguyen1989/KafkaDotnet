namespace KafkaDotnet.NotificationService.Channels;

/// <summary>
/// Abstraction over notification delivery channels.
/// In production: inject an email provider (SendGrid, SES) or push service (Firebase).
/// For now, a stub logs the notification — swap the implementation in Program.cs.
/// </summary>
public interface INotificationChannel
{
    Task SendAsync(NotificationMessage message, CancellationToken ct = default);
}

public sealed record NotificationMessage(
    string RecipientId,         // CustomerId — resolved to email/phone in real impl
    string Subject,
    string Body,
    string NotificationType,    // "order_confirmed", "payment_captured", "order_cancelled"
    Dictionary<string, string> Metadata
);

/// <summary>
/// Stub: logs the notification. Replace with SendGrid/SES/Firebase in production.
/// </summary>
public sealed class LoggingNotificationChannel(ILogger<LoggingNotificationChannel> logger)
    : INotificationChannel
{
    public Task SendAsync(NotificationMessage message, CancellationToken ct = default)
    {
        logger.LogInformation(
            "[NOTIFICATION] Type={Type} Recipient={Recipient} Subject={Subject}",
            message.NotificationType, message.RecipientId, message.Subject);
        return Task.CompletedTask;
    }
}
