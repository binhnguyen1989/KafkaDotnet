using KafkaDotnet.Infrastructure.Kafka.Topics;
using Microsoft.AspNetCore.Mvc;

namespace KafkaDotnet.OrderService.Controllers;

/// <summary>
/// Read-only endpoint for observing active partition migrations.
/// Called by operators and Grafana dashboards to monitor migration progress.
///
/// GET /api/kafka/migrations         → list all active migrations
/// GET /api/kafka/migrations/{topic} → status of a specific topic
/// </summary>
[ApiController]
[Route("api/kafka/migrations")]
public sealed class PartitionMigrationController(
    PartitionMigrationState migrationState
) : ControllerBase
{
    [HttpGet]
    [ProducesResponseType<List<MigrationStatusDto>>(StatusCodes.Status200OK)]
    public async Task<IActionResult> GetAll()
    {
        var records = await migrationState.GetAllActiveAsync();
        return Ok(records.Select(ToDto));
    }

    [HttpGet("{topic}")]
    [ProducesResponseType<MigrationStatusDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> Get(string topic)
    {
        var record = await migrationState.GetAsync(Uri.UnescapeDataString(topic));
        if (record is null) return NotFound(new { message = $"No active migration for topic '{topic}'" });
        return Ok(ToDto(record));
    }

    private static MigrationStatusDto ToDto(MigrationRecord r) => new(
        Topic:          r.Topic,
        ShadowTopic:    r.ShadowTopic,
        Phase:          r.Phase.ToString(),
        OldPartitions:  r.OldPartitions,
        NewPartitions:  r.NewPartitions,
        StartedAt:      r.StartedAt,
        PhaseEnteredAt: r.PhaseEnteredAt,
        ElapsedSeconds: (int)(DateTime.UtcNow - r.StartedAt).TotalSeconds,
        InitiatedBy:    r.InitiatedBy
    );
}

public sealed record MigrationStatusDto(
    string   Topic,
    string   ShadowTopic,
    string   Phase,
    int      OldPartitions,
    int      NewPartitions,
    DateTime StartedAt,
    DateTime? PhaseEnteredAt,
    int      ElapsedSeconds,
    string?  InitiatedBy
);
