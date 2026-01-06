namespace OrderProcessing.Core.Commands;

/// <summary>
/// CQRS Command pattern - represents write intent
/// </summary>
public sealed record ProcessOrderCommand(
    string ProductId,
    int Quantity,
    decimal Price
);

public sealed record ProcessOrderResult(
    bool Success,
    Guid? OrderId,
    string? ErrorMessage
);
