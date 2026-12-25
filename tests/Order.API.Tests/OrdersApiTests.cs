using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Order.Persistence.Data;
using OrderSystem.Shared;

namespace Order.API.Tests;

public sealed class OrdersApiTests
{
    [Fact]
    public async Task PostOrders_RejectsAnOrderWithoutCustomerOrItems()
    {
        using var factory = new OrderApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.PostAsJsonAsync("/orders", new
        {
            customerName = " ",
            items = Array.Empty<object>()
        });

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Fact]
    public async Task PostOrders_PersistsOrderItemsAndOutboxEvent()
    {
        using var factory = new OrderApiFactory();
        using var client = factory.CreateClient();
        var correlationId = Guid.NewGuid().ToString("D");
        client.DefaultRequestHeaders.Add(CorrelationId.HttpHeaderName, correlationId);

        using var response = await client.PostAsJsonAsync("/orders", new
        {
            customerName = "  Test Customer  ",
            items = new[]
            {
                new { productName = "Product A", quantity = 2, unitPrice = 10m },
                new { productName = "Product B", quantity = 1, unitPrice = 5m }
            }
        });

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var created = await response.Content.ReadFromJsonAsync<OrderResponse>();
        Assert.NotNull(created);
        Assert.Equal("Test Customer", created.CustomerName);
        Assert.Equal("Pending", created.Status);
        Assert.Equal(25m, created.TotalAmount);
        Assert.Equal(2, created.Items.Count);
        Assert.NotEqual(default, created.CreatedAt);
        Assert.Equal(correlationId, response.Headers.GetValues(CorrelationId.HttpHeaderName).Single());

        using var scope = factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        var outboxMessage = await db.OutboxMessages.SingleAsync();
        Assert.Equal(OrderEventTypes.OrderCreated, outboxMessage.EventType);
        var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(outboxMessage.Payload);
        Assert.NotNull(orderEvent);
        Assert.Equal(correlationId, orderEvent.CorrelationId);

        using var detailResponse = await client.GetAsync($"/orders/{created.Id}");
        Assert.Equal(HttpStatusCode.OK, detailResponse.StatusCode);
        var detail = await detailResponse.Content.ReadFromJsonAsync<OrderResponse>();
        Assert.NotNull(detail);
        Assert.Equal(created.Id, detail.Id);
        Assert.Equal(created.Items.Count, detail.Items.Count);

        using var listResponse = await client.GetAsync("/orders");
        Assert.Equal(HttpStatusCode.OK, listResponse.StatusCode);
        var orders = await listResponse.Content.ReadFromJsonAsync<List<OrderResponse>>();
        Assert.NotNull(orders);
        Assert.Contains(orders, order => order.Id == created.Id);
    }

    [Fact]
    public async Task PostOrders_ReplacesAnInvalidCorrelationIdWithGeneratedId()
    {
        using var factory = new OrderApiFactory();
        using var client = factory.CreateClient();
        client.DefaultRequestHeaders.Add(CorrelationId.HttpHeaderName, "invalid-correlation");

        using var response = await client.PostAsJsonAsync("/orders", new
        {
            customerName = "Correlation Test",
            items = new[]
            {
                new { productName = "Product", quantity = 1, unitPrice = 5m }
            }
        });

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var responseCorrelationId = response.Headers.GetValues(CorrelationId.HttpHeaderName).Single();
        Assert.True(Guid.TryParse(responseCorrelationId, out _));

        using var scope = factory.Services.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
        var outboxMessage = await db.OutboxMessages.SingleAsync();
        var orderEvent = JsonSerializer.Deserialize<OrderCreatedEvent>(outboxMessage.Payload);
        Assert.NotNull(orderEvent);
        Assert.Equal(responseCorrelationId, orderEvent.CorrelationId);
    }

    [Fact]
    public async Task GetOrder_ReturnsNotFoundForAnUnknownId()
    {
        using var factory = new OrderApiFactory();
        using var client = factory.CreateClient();

        using var response = await client.GetAsync($"/orders/{Guid.NewGuid()}");

        Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
    }
}
