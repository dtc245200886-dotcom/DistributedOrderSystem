using System.Globalization;
using System.Text;

namespace OrderSystem.Shared;

public static class CorrelationId
{
    public const string HttpHeaderName = "X-Correlation-ID";
    public const string RabbitMqHeaderName = "x-correlation-id";

    public static string CreateOrNormalize(string? value) =>
        Guid.TryParse(value, out var correlationId)
            ? correlationId.ToString("D")
            : Guid.NewGuid().ToString("D");

    public static string? ReadFromHeaders(IDictionary<string, object?>? headers)
    {
        if (headers is null || !headers.TryGetValue(RabbitMqHeaderName, out var value))
        {
            return null;
        }

        var text = value switch
        {
            string stringValue => stringValue,
            byte[] bytes => Encoding.UTF8.GetString(bytes),
            ReadOnlyMemory<byte> memory => Encoding.UTF8.GetString(memory.Span),
            _ => null
        };

        return Guid.TryParse(text, out var correlationId)
            ? correlationId.ToString("D")
            : null;
    }
}

public static class RabbitMqConstants
{
    // Queue 1: Order.API đẩy yêu cầu xử lý -> Order.Worker nhận
    public const string OrderCreatedQueue = "order.created.queue";
    public const string OrderCreatedRetryQueue = "order.created.retry.queue";
    public const string OrderCreatedDeadLetterQueue = "order.created.dead-letter.queue";

    // Queue 2: Order.Worker báo đổi trạng thái -> Notification.Service nhận
    public const string OrderStatusChangedQueue = "order.status.changed.queue";
    public const string OrderStatusChangedRetryQueue = "order.status.changed.retry.queue";
    public const string OrderStatusChangedDeadLetterQueue = "order.status.changed.dead-letter.queue";
}

public static class RabbitMqRetryPolicy
{
    public const string RetryCountHeader = "x-retry-count";
    public const int MaxRetryAttempts = 3;
    public const int RetryDelayMilliseconds = 5000;

    public static bool TryGetNextRetryCount(IDictionary<string, object?>? headers, out int retryCount)
    {
        var currentCount = ReadRetryCount(headers);
        if (currentCount >= MaxRetryAttempts)
        {
            retryCount = currentCount;
            return false;
        }

        retryCount = currentCount + 1;
        return true;
    }

    public static IDictionary<string, object?> WithRetryCount(
        IDictionary<string, object?>? headers,
        int retryCount)
    {
        var updatedHeaders = headers is null
            ? new Dictionary<string, object?>()
            : new Dictionary<string, object?>(headers);
        updatedHeaders[RetryCountHeader] = retryCount;
        return updatedHeaders;
    }

    private static int ReadRetryCount(IDictionary<string, object?>? headers)
    {
        if (headers is null || !headers.TryGetValue(RetryCountHeader, out var value))
        {
            return 0;
        }

        var parsed = value switch
        {
            byte number => number,
            short number => number,
            int number => number,
            long number when number <= int.MaxValue && number >= int.MinValue => (int)number,
            string text when int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) => number,
            byte[] bytes when int.TryParse(Encoding.UTF8.GetString(bytes), NumberStyles.Integer, CultureInfo.InvariantCulture, out var number) => number,
            _ => MaxRetryAttempts
        };

        return parsed < 0 ? MaxRetryAttempts : parsed;
    }
}

public static class OrderEventTypes
{
    public const string OrderCreated = "OrderCreated";
    public const string OrderStatusChanged = "OrderStatusChanged";
}

// Message 1: Gửi khi có đơn hàng mới tạo
public record OrderCreatedEvent(
    Guid OrderId,
    string CustomerName,
    decimal TotalAmount,
    DateTime CreatedAt,
    string? CorrelationId = null
);

// Message 2: Gửi mỗi khi Worker cập nhật trạng thái đơn hàng
public record OrderStatusChangedEvent(
    Guid OrderId,
    string CustomerName,
    string OldStatus,
    string NewStatus,
    string Message,
    DateTime Timestamp,
    string? CorrelationId = null
);
