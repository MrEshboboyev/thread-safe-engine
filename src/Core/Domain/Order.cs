namespace OrderProcessing.Core.Domain;

/// <summary>
/// Immutable order aggregate root. Protects business invariants.
/// Using record for value-based equality and immutability.
/// </summary>
public sealed record Order(
    Guid OrderId,
    string ProductId,
    int Quantity,
    decimal Price,
    DateTime CreatedAt,
    OrderStatus Status
)
{
    /// <summary>
    /// Factory method enforcing business rules
    /// </summary>
    public static Order Create(string productId, int quantity, decimal price)
    {
        if (quantity <= 0)
            throw new ArgumentException("Quantity must be positive", nameof(quantity));

        if (price <= 0)
            throw new ArgumentException("Price must be positive", nameof(price));

        return new Order(
            Guid.NewGuid(),
            productId,
            quantity,
            price,
            DateTime.UtcNow,
            OrderStatus.Pending
        );
    }

    public Order MarkAsProcessed() => this with { Status = OrderStatus.Processed };
    public Order MarkAsFailed() => this with { Status = OrderStatus.Failed };
}

public enum OrderStatus
{
    Pending,
    Processed,
    Failed
}
