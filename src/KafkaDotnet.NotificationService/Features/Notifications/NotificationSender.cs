using System.Net;
using System.Net.Mail;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDotnet.NotificationService.Features.Notifications;

public sealed record NotificationRequest(
    string To,
    string Subject,
    string Template,
    Dictionary<string, string> Data
);

public interface INotificationSender
{
    Task SendAsync(NotificationRequest request, CancellationToken ct = default);
}

/// <summary>
/// SMTP-based notification sender.
/// Configured via NotificationOptions (SmtpHost, SmtpPort, SmtpUser, SmtpPassword).
/// In production: replace with SendGrid SDK, AWS SES, or similar transactional email service.
/// The interface abstraction means the consumer code doesn't change when the provider changes.
/// </summary>
public sealed class SmtpNotificationSender(
    IOptions<NotificationOptions> options,
    ILogger<SmtpNotificationSender> logger
) : INotificationSender
{
    public async Task SendAsync(NotificationRequest request, CancellationToken ct = default)
    {
        var opts = options.Value;

        if (string.IsNullOrEmpty(opts.SmtpHost))
        {
            // Log-only mode when SMTP not configured (dev/staging without real email)
            logger.LogInformation(
                "[NOTIFICATION-STUB] To={To} Subject={Subject} Template={Template} Data={Data}",
                request.To, request.Subject, request.Template,
                string.Join(", ", request.Data.Select(kv => $"{kv.Key}={kv.Value}")));
            return;
        }

        using var client = new SmtpClient(opts.SmtpHost, opts.SmtpPort)
        {
            Credentials    = new NetworkCredential(opts.SmtpUser, opts.SmtpPassword),
            EnableSsl      = opts.SmtpPort == 587 || opts.SmtpPort == 465,
            DeliveryMethod = SmtpDeliveryMethod.Network
        };

        // Simple template rendering — in production use Razor, Fluid, or Handlebars.NET
        var body = RenderTemplate(request.Template, request.Data);

        var message = new MailMessage(opts.FromAddress, request.To, request.Subject, body)
        {
            IsBodyHtml = true
        };

        await client.SendMailAsync(message, ct);

        logger.LogInformation(
            "Notification sent: To={To} Subject={Subject} Template={Template}",
            request.To, request.Subject, request.Template);
    }

    private static string RenderTemplate(string template, Dictionary<string, string> data)
    {
        // Minimal template: replace {{key}} with values
        var content = template switch
        {
            "order-confirmed"  => "<h2>Your order is confirmed!</h2><p>Order ID: {{orderId}}</p><p>Total: ${{totalAmount}}</p>",
            "payment-receipt"  => "<h2>Payment Receipt</h2><p>Order: {{orderId}}</p><p>Amount: {{amount}} {{currency}}</p><p>Ref: {{gatewayReference}}</p>",
            "order-cancelled"  => "<h2>Order Cancelled</h2><p>Order: {{orderId}}</p><p>Reason: {{reason}}</p>",
            _                  => $"<p>Notification: {template}</p>"
        };

        foreach (var (key, value) in data)
            content = content.Replace($"{{{{{key}}}}}", value);

        return content;
    }
}

public sealed class NotificationOptions
{
    public string SmtpHost     { get; set; } = "";
    public int    SmtpPort     { get; set; } = 587;
    public string SmtpUser     { get; set; } = "";
    public string SmtpPassword { get; set; } = "";
    public string FromAddress  { get; set; } = "noreply@kafkadotnet.example.com";
}
