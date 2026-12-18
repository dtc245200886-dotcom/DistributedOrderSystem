using Microsoft.EntityFrameworkCore;
using Order.Persistence.Data;
using Order.Persistence.Models;

namespace Notification.Service.Services;

public sealed class NotificationMessageDeduplicator(OrderDbContext dbContext)
{
    public async Task<bool> ProcessOnceAsync(
        Guid messageId,
        Func<CancellationToken, Task> process,
        CancellationToken cancellationToken)
    {
        if (await dbContext.ProcessedMessages.AnyAsync(
                message => message.Id == messageId,
                cancellationToken))
        {
            return false;
        }

        await process(cancellationToken);
        dbContext.ProcessedMessages.Add(new ProcessedMessage { Id = messageId });
        await dbContext.SaveChangesAsync(cancellationToken);
        return true;
    }
}
