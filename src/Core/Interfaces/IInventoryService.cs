namespace OrderProcessing.Core.Interfaces;

public interface IInventoryService
{
    /// <summary>
    /// Thread-safe inventory check and decrement using optimistic concurrency
    /// </summary>
    Task<bool> TryReserveStockAsync(string productId, int quantity, CancellationToken ct = default);

    Task<int> GetStockLevelAsync(string productId, CancellationToken ct = default);

    Task RestoreStockAsync(string productId, int quantity, CancellationToken ct = default);
}
