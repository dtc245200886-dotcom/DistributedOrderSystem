extern alias NotificationService;

using Microsoft.Data.Sqlite;
using Microsoft.EntityFrameworkCore;
using Order.Persistence.Data;

namespace Order.API.Tests;

public sealed class NotificationMessageDeduplicatorTests
{
    [Fact]
    public async Task ProcessOnceAsync_DeliversOnceAndAllowsRetryWhenDeliveryFails()
    {
        await using var connection = new SqliteConnection("Data Source=:memory:");
        await connection.OpenAsync();
        var options = new DbContextOptionsBuilder<OrderDbContext>()
            .UseSqlite(connection)
            .Options;

        await using var dbContext = new OrderDbContext(options);
        await dbContext.Database.EnsureCreatedAsync();
        var deduplicator = new NotificationService::Notification.Service.Services.NotificationMessageDeduplicator(dbContext);
        var messageId = Guid.NewGuid();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            deduplicator.ProcessOnceAsync(
                messageId,
                _ => throw new InvalidOperationException("Temporary SignalR delivery failure."),
                CancellationToken.None));

        var deliveryCount = 0;
        var firstDelivery = await deduplicator.ProcessOnceAsync(
            messageId,
            _ =>
            {
                deliveryCount++;
                return Task.CompletedTask;
            },
            CancellationToken.None);
        var duplicateDelivery = await deduplicator.ProcessOnceAsync(
            messageId,
            _ =>
            {
                deliveryCount++;
                return Task.CompletedTask;
            },
            CancellationToken.None);

        Assert.True(firstDelivery);
        Assert.False(duplicateDelivery);
        Assert.Equal(1, deliveryCount);
    }
}
