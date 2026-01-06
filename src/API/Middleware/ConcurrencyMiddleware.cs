namespace OrderProcessing.API.Middleware;

/// <summary>
/// Request-level concurrency limiting using SemaphoreSlim.
/// Prevents thread pool starvation by rejecting requests when at capacity.
/// 
/// Why SemaphoreSlim vs Manual Counters?
/// - Built-in async/await support (no thread blocking)
/// - Fair queuing (FIFO)
/// - Kernel-efficient compared to Semaphore (user-mode fast path)
/// 
/// When to use vs Rate Limiting?
/// - Rate Limiting: Controls requests per time window (e.g., 1000 req/min)
/// - Concurrency Limiting: Controls simultaneous in-flight requests (e.g., max 100 concurrent)
/// </summary>
public sealed class ConcurrencyMiddleware(RequestDelegate next, int maxConcurrentRequests = 1000)
{
    private readonly SemaphoreSlim _semaphore = new(maxConcurrentRequests, maxConcurrentRequests);

    public async Task InvokeAsync(HttpContext context)
    {
        // Try to acquire permit with timeout
        var acquired = await _semaphore.WaitAsync(TimeSpan.FromSeconds(5), context.RequestAborted);

        if (!acquired)
        {
            context.Response.StatusCode = StatusCodes.Status503ServiceUnavailable;
            await context.Response.WriteAsync("Server at capacity. Please retry.");
            return;
        }

        try
        {
            await next(context);
        }
        finally
        {
            _semaphore.Release(); // Always release, even on exception
        }
    }
}
