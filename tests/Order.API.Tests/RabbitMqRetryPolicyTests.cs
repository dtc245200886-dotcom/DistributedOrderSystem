using OrderSystem.Shared;

namespace Order.API.Tests;

public sealed class RabbitMqRetryPolicyTests
{
    [Fact]
    public void TryGetNextRetryCount_StartsWithFirstRetryWhenHeaderIsMissing()
    {
        var shouldRetry = RabbitMqRetryPolicy.TryGetNextRetryCount(null, out var retryCount);

        Assert.True(shouldRetry);
        Assert.Equal(1, retryCount);
    }

    [Fact]
    public void TryGetNextRetryCount_AllowsRetriesUntilConfiguredLimit()
    {
        var headers = new Dictionary<string, object?>
        {
            [RabbitMqRetryPolicy.RetryCountHeader] = 2L
        };

        var shouldRetry = RabbitMqRetryPolicy.TryGetNextRetryCount(headers, out var retryCount);

        Assert.True(shouldRetry);
        Assert.Equal(RabbitMqRetryPolicy.MaxRetryAttempts, retryCount);
    }

    [Fact]
    public void TryGetNextRetryCount_RejectsMessagesAtOrBeyondLimit()
    {
        var headers = new Dictionary<string, object?>
        {
            [RabbitMqRetryPolicy.RetryCountHeader] = RabbitMqRetryPolicy.MaxRetryAttempts
        };

        var shouldRetry = RabbitMqRetryPolicy.TryGetNextRetryCount(headers, out _);

        Assert.False(shouldRetry);
    }

    [Fact]
    public void TryGetNextRetryCount_SendsMalformedRetryMetadataToDeadLetterPath()
    {
        var headers = new Dictionary<string, object?>
        {
            [RabbitMqRetryPolicy.RetryCountHeader] = new object()
        };

        var shouldRetry = RabbitMqRetryPolicy.TryGetNextRetryCount(headers, out _);

        Assert.False(shouldRetry);
    }
}
