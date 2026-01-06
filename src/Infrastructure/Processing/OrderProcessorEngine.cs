using OrderProcessing.Core.Commands;
using OrderProcessing.Core.Domain;
using OrderProcessing.Core.Interfaces;
using OrderProcessing.Infrastructure.Services;
using System.Threading.Channels;

namespace OrderProcessing.Infrastructure.Processing;

/// <summary>
/// High-performance order processing engine using System.Threading.Channels.
/// Implements Producer/Consumer pattern for decoupled, scalable processing.
/// 
/// Architecture:
/// - Bounded channel prevents memory exhaustion under load
/// - Multiple background workers process orders concurrently
/// - Back-pressure automatically throttles producers when queue is full
/// </summary>
public sealed class OrderProcessorEngine : IAsyncDisposable
{
    private readonly Channel<ProcessOrderCommand> _orderChannel;
    private readonly IInventoryService _inventoryService;
    private readonly IDistributedLockManager _lockManager;
    private readonly Task[] _workers;
    private readonly CancellationTokenSource _cts;

    // Metrics for observability
    private long _processedCount;
    private long _failedCount;

    public OrderProcessorEngine(
        IInventoryService inventoryService,
        IDistributedLockManager lockManager,
        int workerCount = 10,
        int channelCapacity = 10000)
    {
        _inventoryService = inventoryService;
        _lockManager = lockManager;
        _cts = new CancellationTokenSource();

        // Bounded channel with Wait strategy for natural backpressure
        // BoundedChannelFullMode.Wait: Producers block when full (prevents data loss)
        // BoundedChannelFullMode.DropWrite: Fast but loses data (use for non-critical telemetry)
        _orderChannel = Channel.CreateBounded<ProcessOrderCommand>(new BoundedChannelOptions(channelCapacity)
        {
            FullMode = BoundedChannelFullMode.Wait,
            SingleReader = false, // Multiple workers
            SingleWriter = false  // Multiple API endpoints
        });

        // Spawn background workers
        _workers = new Task[workerCount];
        for (int i = 0; i < workerCount; i++)
        {
            _workers[i] = ProcessOrdersAsync(_cts.Token);
        }
    }

    /// <summary>
    /// Submits order to the processing queue.
    /// Async to support backpressure without blocking threads.
    /// </summary>
    public async Task<bool> EnqueueOrderAsync(ProcessOrderCommand command, CancellationToken ct = default)
    {
        try
        {
            await _orderChannel.Writer.WriteAsync(command, ct);
            return true;
        }
        catch (ChannelClosedException)
        {
            return false; // Engine is shutting down
        }
    }

    /// <summary>
    /// Background worker processing orders from the channel.
    /// Each worker runs independently, competing for items via the channel.
    /// 
    /// Why ChannelReader.ReadAllAsync?
    /// - Efficient async enumeration without explicit while loops
    /// - Automatically handles completion signaling
    /// - No busy-waiting, scheduler-friendly
    /// </summary>
    private async Task ProcessOrdersAsync(CancellationToken ct)
    {
        await foreach (var command in _orderChannel.Reader.ReadAllAsync(ct))
        {
            try
            {
                await ProcessSingleOrderAsync(command, ct);
                Interlocked.Increment(ref _processedCount);
            }
            catch (Exception ex)
            {
                Interlocked.Increment(ref _failedCount);
                // In production: Log to structured logger (Serilog/OpenTelemetry)
                Console.WriteLine($"Order processing failed: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Processes a single order with distributed locking for idempotency.
    /// 
    /// Critical Section: Stock reservation must be atomic across instances.
    /// Without distributed locking, two instances could oversell inventory.
    /// </summary>
    private async Task<ProcessOrderResult> ProcessSingleOrderAsync(
        ProcessOrderCommand command,
        CancellationToken ct)
    {
        var lockKey = $"order:product:{command.ProductId}";

        // Acquire distributed lock with 5-second expiry
        await using var lockHandle = await _lockManager.AcquireLockAsync(
            lockKey,
            TimeSpan.FromSeconds(5),
            ct);

        if (lockHandle == null)
        {
            return new ProcessOrderResult(false, null, "Failed to acquire lock");
        }

        // Critical section protected by distributed lock
        var reserved = await _inventoryService.TryReserveStockAsync(
            command.ProductId,
            command.Quantity,
            ct);

        if (!reserved)
        {
            return new ProcessOrderResult(false, null, "Insufficient inventory");
        }

        // Create order aggregate
        var order = Order.Create(command.ProductId, command.Quantity, command.Price);

        // Simulate payment processing with retry policy
        var paymentSuccess = await ProcessPaymentWithRetryAsync(order, ct);

        if (!paymentSuccess)
        {
            // Compensating transaction: restore inventory
            await _inventoryService.RestoreStockAsync(command.ProductId, command.Quantity, ct);
            return new ProcessOrderResult(false, null, "Payment failed");
        }

        // In production: Persist to database, publish domain event
        return new ProcessOrderResult(true, order.OrderId, null);
    }

    /// <summary>
    /// Simulates payment processing with resilience policies.
    /// In production: Use Polly for retry, circuit breaker, timeout
    /// </summary>
    private async Task<bool> ProcessPaymentWithRetryAsync(Order order, CancellationToken ct)
    {
        // Simulate external payment API call
        await Task.Delay(10, ct); // Realistic network latency
        return true; // Simplified for demo
    }

    public long GetProcessedCount() => Interlocked.Read(ref _processedCount);
    public long GetFailedCount() => Interlocked.Read(ref _failedCount);
    public int GetQueueDepth() => _orderChannel.Reader.Count;

    public async ValueTask DisposeAsync()
    {
        // Graceful shutdown sequence
        _orderChannel.Writer.Complete(); // Signal no more writes
        await _cts.CancelAsync(); // Cancel workers
        await Task.WhenAll(_workers); // Wait for workers to drain queue
        _cts.Dispose();
    }
}
