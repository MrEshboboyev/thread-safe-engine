using OrderProcessing.Core.Interfaces;
using System.Collections.Concurrent;

namespace OrderProcessing.Infrastructure.Services;

/// <summary>
/// High-performance inventory service using lock-free operations.
/// Prevents "overselling" through atomic Compare-And-Swap (CAS) operations.
/// </summary>
public sealed class ThreadSafeInventoryService : IInventoryService
{
    // Using ConcurrentDictionary for thread-safe dictionary operations
    private readonly ConcurrentDictionary<string, StockItem> _inventory = new();

    public ThreadSafeInventoryService()
    {
        // Seed initial inventory
        _inventory["PRODUCT-001"] = new StockItem(1000);
        _inventory["PRODUCT-002"] = new StockItem(500);
        _inventory["PRODUCT-003"] = new StockItem(1); // For race condition testing
    }

    /// <summary>
    /// Lock-free reservation using Interlocked.CompareExchange.
    /// This prevents the ABA problem and ensures atomic read-modify-write.
    /// 
    /// Why Interlocked vs Lock?
    /// - Lock: ~100-500ns, kernel transition, potential for deadlock
    /// - Interlocked: ~10-50ns, user-mode only, wait-free algorithm
    /// 
    /// Trade-off: Interlocked requires spin-retry under contention (CAS loop)
    /// but avoids the catastrophic performance cliff of lock convoys.
    /// </summary>
    public Task<bool> TryReserveStockAsync(string productId, int quantity, CancellationToken ct = default)
    {
        if (!_inventory.TryGetValue(productId, out var stockItem))
            return Task.FromResult(false);

        // Optimistic concurrency: Read-Compare-Swap loop
        // This is a classic lock-free pattern
        while (true)
        {
            var currentStock = stockItem.CurrentStock;

            // Invariant: Never allow negative inventory
            if (currentStock < quantity)
                return Task.FromResult(false);

            var newStock = currentStock - quantity;

            // Atomic CAS: Only update if value hasn't changed since we read it
            // If another thread modified it, originalValue != currentStock, and we retry
            var originalValue = Interlocked.CompareExchange(
                ref stockItem.CurrentStock,
                newStock,
                currentStock
            );

            if (originalValue == currentStock)
            {
                // Success! We atomically decremented the stock
                return Task.FromResult(true);
            }

            // CAS failed due to contention, spin and retry
            // In high-contention scenarios, consider exponential backoff
            Thread.SpinWait(10); // Reduced CPU usage vs tight loop
        }
    }

    public Task<int> GetStockLevelAsync(string productId, CancellationToken ct = default)
    {
        if (!_inventory.TryGetValue(productId, out var stockItem))
            return Task.FromResult(0);

        // Volatile read ensures we see the latest value across threads
        return Task.FromResult(Volatile.Read(ref stockItem.CurrentStock));
    }

    public Task RestoreStockAsync(string productId, int quantity, CancellationToken ct = default)
    {
        if (_inventory.TryGetValue(productId, out var stockItem))
        {
            // Atomic addition without lock
            Interlocked.Add(ref stockItem.CurrentStock, quantity);
        }

        return Task.CompletedTask;
    }

    /// <summary>
    /// Mutable reference type required for Interlocked operations.
    /// The 'ref' in Interlocked.CompareExchange requires a memory location.
    /// </summary>
    private sealed class StockItem(int initialStock)
    {
        public int CurrentStock = initialStock;
    }
}
