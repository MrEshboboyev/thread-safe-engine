using System.Collections.Concurrent;

namespace OrderProcessing.Infrastructure.Services;

/// <summary>
/// Simulates Redis-based distributed locking (Redlock algorithm).
/// In production, use StackExchange.Redis with SET NX EX for atomic lock acquisition.
/// 
/// Why Distributed Locks?
/// - Prevents duplicate processing across multiple service instances
/// - Ensures mutual exclusion in distributed systems
/// - Critical for idempotency in payment processing
/// </summary>
public interface IDistributedLockManager
{
    Task<IAsyncDisposable?> AcquireLockAsync(string resource, TimeSpan expiry, CancellationToken ct = default);
}

public sealed class DistributedLockManager : IDistributedLockManager
{
    // Simulated Redis store - in production, use IConnectionMultiplexer
    private readonly ConcurrentDictionary<string, LockEntry> _locks = new();

    /// <summary>
    /// Acquires a distributed lock with automatic expiry to prevent deadlocks.
    /// 
    /// Why Expiry?
    /// If a process crashes while holding a lock, the expiry ensures eventual release.
    /// This is crucial for high-availability systems.
    /// </summary>
    public async Task<IAsyncDisposable?> AcquireLockAsync(
        string resource,
        TimeSpan expiry,
        CancellationToken ct = default)
    {
        var lockId = Guid.NewGuid();
        var expiryTime = DateTime.UtcNow.Add(expiry);

        // Spin-wait with exponential backoff
        var attempt = 0;
        while (attempt < 100) // Max attempts to prevent infinite loops
        {
            var lockEntry = new LockEntry(lockId, expiryTime);

            // Try to add the lock (atomic operation in ConcurrentDictionary)
            if (_locks.TryAdd(resource, lockEntry))
            {
                return new DistributedLock(this, resource, lockId);
            }

            // Check if existing lock has expired
            if (_locks.TryGetValue(resource, out var existing) && existing.IsExpired)
            {
                // Try to replace expired lock
                if (_locks.TryUpdate(resource, lockEntry, existing))
                {
                    return new DistributedLock(this, resource, lockId);
                }
            }

            // Exponential backoff: 2^attempt ms, capped at 100ms
            var delayMs = Math.Min(1 << attempt, 100);
            await Task.Delay(delayMs, ct);
            attempt++;
        }

        return null; // Failed to acquire lock
    }

    private void ReleaseLock(string resource, Guid lockId)
    {
        // Only release if we still own the lock (prevent releasing someone else's lock)
        if (_locks.TryGetValue(resource, out var entry) && entry.LockId == lockId)
        {
            _locks.TryRemove(resource, out _);
        }
    }

    private sealed record LockEntry(Guid LockId, DateTime ExpiryTime)
    {
        public bool IsExpired => DateTime.UtcNow > ExpiryTime;
    }

    private sealed class DistributedLock(
        DistributedLockManager manager,
        string resource,
        Guid lockId) : IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            manager.ReleaseLock(resource, lockId);
            return ValueTask.CompletedTask;
        }
    }
}
