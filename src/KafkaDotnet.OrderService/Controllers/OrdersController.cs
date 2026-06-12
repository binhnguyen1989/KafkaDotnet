using KafkaDotnet.OrderService.Features.Orders.Commands;
using KafkaDotnet.OrderService.Features.Orders.Queries;
using MediatR;
using Microsoft.AspNetCore.Mvc;

namespace KafkaDotnet.OrderService.Controllers;

[ApiController]
[Route("api/orders")]
public sealed class OrdersController(IMediator mediator) : ControllerBase
{
    // POST /api/orders
    [HttpPost]
    [ProducesResponseType<CreateOrderResponse>(StatusCodes.Status201Created)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    public async Task<IActionResult> CreateOrder(
        [FromBody] CreateOrderCommand command,
        CancellationToken ct)
    {
        var result = await mediator.Send(command, ct);

        return result.IsSuccess
            ? CreatedAtAction(nameof(GetOrder), new { id = result.Value!.OrderId }, result.Value)
            : BadRequest(new ProblemDetails { Title = result.Error });
    }

    // GET /api/orders/{id}
    [HttpGet("{id:guid}")]
    [ProducesResponseType<OrderDetailDto>(StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> GetOrder(Guid id, CancellationToken ct)
    {
        var result = await mediator.Send(new GetOrderQuery(id), ct);

        return result.IsSuccess
            ? Ok(result.Value)
            : NotFound(new ProblemDetails { Title = result.Error });
    }

    // DELETE /api/orders/{id}
    [HttpDelete("{id:guid}")]
    [ProducesResponseType(StatusCodes.Status204NoContent)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<IActionResult> CancelOrder(
        Guid id,
        [FromBody] CancelOrderRequest request,
        CancellationToken ct)
    {
        var result = await mediator.Send(new CancelOrderCommand(id, request.Reason), ct);

        if (!result.IsSuccess)
        {
            if (result.Error!.Contains("not found"))
                return NotFound(new ProblemDetails { Title = result.Error });

            return BadRequest(new ProblemDetails { Title = result.Error });
        }

        return NoContent();
    }
}

public sealed record CancelOrderRequest(string Reason);
