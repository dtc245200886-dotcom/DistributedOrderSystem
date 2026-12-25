using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.SignalR;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Notification.Service.Hubs;
using OrderSystem.Shared;

namespace Notification.Service.Services;

public class NotificationWorker : BackgroundService
{
    private readonly ILogger<NotificationWorker> _logger;
    private readonly IHubContext<OrderNotificationHub> _hubContext;
    private readonly IConfiguration _configuration;
    private readonly NotificationWorkerStatus _workerStatus;
    private readonly IServiceScopeFactory _scopeFactory;

    public NotificationWorker(
        ILogger<NotificationWorker> logger,
        IHubContext<OrderNotificationHub> hubContext,
        IConfiguration configuration,
        NotificationWorkerStatus workerStatus,
        IServiceScopeFactory scopeFactory)
    {
        _logger = logger;
        _hubContext = hubContext;
        _configuration = configuration;
        _workerStatus = workerStatus;
        _scopeFactory = scopeFactory;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var hostName = _configuration["RabbitMQ:HostName"];
        var port = _configuration.GetValue<int?>("RabbitMQ:Port");
        var userName = _configuration["RabbitMQ:UserName"];
        var password = _configuration["RabbitMQ:Password"];
        if (string.IsNullOrWhiteSpace(hostName) ||
            string.IsNullOrWhiteSpace(userName) ||
            string.IsNullOrWhiteSpace(password) ||
            port is null or <= 0 or > 65535)
        {
            throw new InvalidOperationException(
                "RabbitMQ:HostName, RabbitMQ:Port, RabbitMQ:UserName, and RabbitMQ:Password must be configured.");
        }

        var factory = new ConnectionFactory
        {
            HostName = hostName,
            Port = port.Value,
            UserName = userName,
            Password = password,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5)
        };

        IConnection? connection = null;
        IChannel? channel = null;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                connection = await factory.CreateConnectionAsync(stoppingToken);
                channel = await connection.CreateChannelAsync(
                    new CreateChannelOptions(true, true),
                    stoppingToken);

                await channel.QueueDeclareAsync(
                    queue: RabbitMqConstants.OrderStatusChangedQueue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: stoppingToken
                );
                await channel.QueueDeclareAsync(
                    queue: RabbitMqConstants.OrderStatusChangedRetryQueue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: new Dictionary<string, object?>
                    {
                        ["x-message-ttl"] = RabbitMqRetryPolicy.RetryDelayMilliseconds,
                        ["x-dead-letter-exchange"] = string.Empty,
                        ["x-dead-letter-routing-key"] = RabbitMqConstants.OrderStatusChangedQueue
                    },
                    cancellationToken: stoppingToken);
                await channel.QueueDeclareAsync(
                    queue: RabbitMqConstants.OrderStatusChangedDeadLetterQueue,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken: stoppingToken);

                _logger.LogInformation("NotificationWorker connected to RabbitMQ successfully.");
                break;
            }
            catch (Exception ex)
            {
                if (channel is not null)
                {
                    await channel.DisposeAsync();
                    channel = null;
                }

                if (connection is not null)
                {
                    await connection.DisposeAsync();
                    connection = null;
                }

                _logger.LogWarning(ex, "NotificationWorker connecting to RabbitMQ failed. Retrying in 5s...");
                await Task.Delay(5000, stoppingToken);
            }
        }

        if (channel == null || connection == null) return;

        try
        {
            var consumer = new AsyncEventingBasicConsumer(channel);
            consumer.ReceivedAsync += async (model, ea) =>
            {
                var correlationId = CorrelationId.CreateOrNormalize(
                    CorrelationId.ReadFromHeaders(ea.BasicProperties.Headers));
                using var logScope = _logger.BeginScope(new Dictionary<string, object?>
                {
                    ["CorrelationId"] = correlationId
                });

                try
                {
                    var body = ea.Body.ToArray();
                    var json = Encoding.UTF8.GetString(body);
                    var statusEvent = JsonSerializer.Deserialize<OrderStatusChangedEvent>(json);

                    if (statusEvent is null ||
                        statusEvent.OrderId == Guid.Empty ||
                        string.IsNullOrWhiteSpace(statusEvent.CustomerName) ||
                        string.IsNullOrWhiteSpace(statusEvent.OldStatus) ||
                        string.IsNullOrWhiteSpace(statusEvent.NewStatus) ||
                        string.IsNullOrWhiteSpace(statusEvent.Message))
                    {
                        _logger.LogWarning("Received an invalid OrderStatusChangedEvent message; discarding it.");
                        await DeadLetterAsync(channel, ea, stoppingToken);
                        return;
                    }

                    statusEvent = statusEvent with { CorrelationId = correlationId };

                    if (!Guid.TryParse(ea.BasicProperties.MessageId, out var messageId))
                    {
                        _logger.LogWarning(
                            "Received OrderStatusChangedEvent for {OrderId} without a valid message ID; discarding it.",
                            statusEvent.OrderId);
                        await DeadLetterAsync(channel, ea, stoppingToken);
                        return;
                    }

                    await using var scope = _scopeFactory.CreateAsyncScope();
                    var deduplicator = scope.ServiceProvider.GetRequiredService<NotificationMessageDeduplicator>();
                    var wasProcessed = await deduplicator.ProcessOnceAsync(
                        messageId,
                        token => _hubContext.Clients
                            .Group(statusEvent.OrderId.ToString())
                            .SendAsync("ReceiveOrderNotification", statusEvent, cancellationToken: token),
                        stoppingToken);

                    if (wasProcessed)
                    {
                        _logger.LogInformation(
                            "Forwarded status event {MessageId} for order {OrderId} to SignalR clients.",
                            messageId,
                            statusEvent.OrderId);
                    }
                    else
                    {
                        _logger.LogInformation(
                            "Ignoring duplicate status event {MessageId} for order {OrderId}.",
                            messageId,
                            statusEvent.OrderId);
                    }

                    await channel.BasicAckAsync(ea.DeliveryTag, multiple: false);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    _logger.LogInformation("Stopping notification processing; the unacknowledged message will be requeued.");
                }
                catch (JsonException ex)
                {
                    _logger.LogError(ex, "Invalid OrderStatusChangedEvent JSON; discarding message.");
                    await DeadLetterAsync(channel, ea, stoppingToken);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error processing status notification message.");
                    await RetryOrDeadLetterAsync(channel, ea, stoppingToken);
                }
            };

            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 1, global: false, cancellationToken: stoppingToken);
            await channel.BasicConsumeAsync(
                queue: RabbitMqConstants.OrderStatusChangedQueue,
                autoAck: false,
                consumer: consumer,
                cancellationToken: stoppingToken
            );
            _workerStatus.SetConsumer(connection, channel);

            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(1000, stoppingToken);
            }
        }
        finally
        {
            _workerStatus.Clear();
            await channel.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    private async Task RetryOrDeadLetterAsync(
        IChannel channel,
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        var retry = RabbitMqRetryPolicy.TryGetNextRetryCount(
            delivery.BasicProperties.Headers,
            out var retryCount);
        var destination = retry
            ? RabbitMqConstants.OrderStatusChangedRetryQueue
            : RabbitMqConstants.OrderStatusChangedDeadLetterQueue;
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = delivery.BasicProperties.MessageId,
            Headers = retry
                ? RabbitMqRetryPolicy.WithRetryCount(delivery.BasicProperties.Headers, retryCount)
                : delivery.BasicProperties.Headers is null
                    ? null
                    : new Dictionary<string, object?>(delivery.BasicProperties.Headers)
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: destination,
            mandatory: true,
            basicProperties: properties,
            body: delivery.Body,
            cancellationToken: cancellationToken);
        await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, cancellationToken);

        if (retry)
        {
            _logger.LogWarning(
                "Status message {MessageId} failed; scheduled retry {RetryCount} of {MaxRetryAttempts}.",
                delivery.BasicProperties.MessageId,
                retryCount,
                RabbitMqRetryPolicy.MaxRetryAttempts);
        }
        else
        {
            _logger.LogError(
                "Status message {MessageId} exhausted retries and was moved to {DeadLetterQueue}.",
                delivery.BasicProperties.MessageId,
                RabbitMqConstants.OrderStatusChangedDeadLetterQueue);
        }
    }

    private async Task DeadLetterAsync(
        IChannel channel,
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        var properties = new BasicProperties
        {
            Persistent = true,
            MessageId = delivery.BasicProperties.MessageId,
            Headers = delivery.BasicProperties.Headers is null
                ? null
                : new Dictionary<string, object?>(delivery.BasicProperties.Headers)
        };

        await channel.BasicPublishAsync(
            exchange: string.Empty,
            routingKey: RabbitMqConstants.OrderStatusChangedDeadLetterQueue,
            mandatory: true,
            basicProperties: properties,
            body: delivery.Body,
            cancellationToken: cancellationToken);
        await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, cancellationToken);
    }
}