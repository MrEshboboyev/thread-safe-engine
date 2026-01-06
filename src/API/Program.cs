using OrderProcessing.API.Middleware;
using OrderProcessing.Core.Commands;
using OrderProcessing.Core.Interfaces;
using OrderProcessing.Infrastructure.Processing;
using OrderProcessing.Infrastructure.Services;

var builder = WebApplication.CreateBuilder(args);

// Service registration with correct lifecycles
// CRITICAL: OrderProcessorEngine is Singleton - it manages long-lived background tasks
// IInventoryService is Singleton - shared state must be thread-safe
// IDistributedLockManager is Singleton - manages distributed coordination
builder.Services.AddSingleton<IInventoryService, ThreadSafeInventoryService>();
builder.Services.AddSingleton<IDistributedLockManager, DistributedLockManager>();
builder.Services.AddSingleton<OrderProcessorEngine>();

// Configure observability
builder.Services.AddHealthChecks();

var app = builder.Build();

// Apply concurrency middleware globally
app.UseMiddleware<ConcurrencyMiddleware>(1000); // Max 1000 concurrent requests

// Minimal API endpoints
app.MapPost("/api/orders", async (
    ProcessOrderCommand command,
    OrderProcessorEngine engine,
    CancellationToken ct) =>
{
    var enqueued = await engine.EnqueueOrderAsync(command, ct);

    return enqueued
        ? Results.Accepted()
        : Results.Problem("Queue is full or engine is shutting down", statusCode: 503);
});

app.MapGet("/api/inventory/{productId}", async (
    string productId,
    IInventoryService inventory,
    CancellationToken ct) =>
{
    var stock = await inventory.GetStockLevelAsync(productId, ct);
    return Results.Ok(new { ProductId = productId, Stock = stock });
});

app.MapGet("/api/metrics", (OrderProcessorEngine engine) =>
{
    return Results.Ok(new
    {
        ProcessedOrders = engine.GetProcessedCount(),
        FailedOrders = engine.GetFailedCount(),
        QueueDepth = engine.GetQueueDepth()
    });
});

app.MapHealthChecks("/health");
app.Run();
