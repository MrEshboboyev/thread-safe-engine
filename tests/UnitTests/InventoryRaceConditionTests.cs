using OrderProcessing.Infrastructure.Services;

namespace OrderProcessing.UnitTests;

/// <summary>
/// Advanced concurrency testing: Simulates real-world race conditions.
/// This test validates that our lock-free inventory service prevents overselling
/// even under extreme contention (100 concurrent threads).
/// 
/// Testing Strategy:
/// 1. Create inventory with quantity = 1 (the "last item")
/// 2. Spawn 100 tasks simultaneously trying to reserve 1 unit
/// 3. Assert that exactly 1 task succeeds and 99 fail
/// 4. Assert that final inventory is never negative
/// </summary>
public sealed class InventoryRaceConditionTests
{
    [Fact]
    public async Task TryReserveStock_UnderExtremeContention_PreventOverselling()
    {
        // Arrange: Create service with 1 unit of stock
        var service = new ThreadSafeInventoryService();
        const string productId = "PRODUCT-003"; // Pre-seeded with 1 unit
        const int concurrentBuyers = 100;

        // Act: Spawn 100 tasks competing for the last item
        var tasks = new Task<bool>[concurrentBuyers];
        var startSignal = new TaskCompletionSource<bool>();

        for (int i = 0; i < concurrentBuyers; i++)
        {
            tasks[i] = Task.Run(async () =>
            {
                // Synchronize start to maximize contention
                await startSignal.Task;
                return await service.TryReserveStockAsync(productId, 1);
            });
        }

        // Release all tasks simultaneously
        startSignal.SetResult(true);

        var results = await Task.WhenAll(tasks);

        // Assert: Exactly one task should succeed
        var successCount = results.Count(r => r);
        Assert.Equal(1, successCount);

        // Assert: Inventory should be exactly 0 (never negative)
        var finalStock = await service.GetStockLevelAsync(productId);
        Assert.Equal(0, finalStock);

        // Additional assertion: No further reservations should succeed
        var shouldFail = await service.TryReserveStockAsync(productId, 1);
        Assert.False(shouldFail);
    }

    [Fact]
    public async Task TryReserveStock_MultipleProducts_NoCrossTalk()
    {
        // Arrange
        var service = new ThreadSafeInventoryService();

        // Act: Reserve from different products concurrently
        var task1 = service.TryReserveStockAsync("PRODUCT-001", 10);
        var task2 = service.TryReserveStockAsync("PRODUCT-002", 10);

        var results = await Task.WhenAll(task1, task2);

        // Assert: Both should succeed (different inventories)
        Assert.All(results, r => Assert.True(r));
    }

    [Fact]
    public async Task DistributedLock_PreventsConcurrentAccess()
    {
        // Arrange
        var lockManager = new DistributedLockManager();
        var sharedCounter = 0;
        const int iterations = 1000;

        // Act: Multiple tasks increment shared counter with distributed lock
        var tasks = Enumerable.Range(0, 10).Select(async _ =>
        {
            for (int i = 0; i < iterations; i++)
            {
                await using var lockHandle = await lockManager.AcquireLockAsync(
                    "test-resource",
                    TimeSpan.FromSeconds(1));

                if (lockHandle != null)
                {
                    // Critical section: Non-atomic increment
                    var temp = sharedCounter;
                    await Task.Delay(1); // Simulate work
                    sharedCounter = temp + 1;
                }
            }
        });

        await Task.WhenAll(tasks);

        // Assert: Counter should equal exactly iterations * task count
        Assert.Equal(iterations * 10, sharedCounter);
    }
}
