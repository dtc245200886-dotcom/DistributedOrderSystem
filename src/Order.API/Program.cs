using Microsoft.EntityFrameworkCore;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Order.API.Services;
using Order.API.Health;
using Order.Persistence.Data;
using Order.Persistence.Models;
using OrderSystem.Shared;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddJsonConsole(options => options.IncludeScopes = true);

// Add services to the container
var connectionString = builder.Configuration.GetConnectionString("DefaultConnection");
builder.Services.AddDbContext<OrderDbContext>(options =>
{
    if (string.IsNullOrWhiteSpace(connectionString))
    {
        throw new InvalidOperationException("ConnectionStrings:DefaultConnection must be configured.");
    }

    options.UseNpgsql(connectionString);
});

var allowedOrigins = builder.Configuration.GetSection("Cors:AllowedOrigins").Get<string[]>() ?? [];
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
        policy.WithOrigins(allowedOrigins)
            .WithExposedHeaders(CorrelationId.HttpHeaderName)
            .AllowAnyHeader()
            .AllowAnyMethod());
});

builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHealthChecks()
    .AddCheck<DatabaseHealthCheck>("postgres", tags: ["ready"]);
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

var app = builder.Build();

// Configure the HTTP request pipeline
app.Use(async (context, next) =>
{
    var correlationId = CorrelationId.CreateOrNormalize(
        context.Request.Headers[CorrelationId.HttpHeaderName].FirstOrDefault());
    context.Request.Headers[CorrelationId.HttpHeaderName] = correlationId;
    context.Response.Headers[CorrelationId.HttpHeaderName] = correlationId;

    using (app.Logger.BeginScope(new Dictionary<string, object?>
    {
        ["CorrelationId"] = correlationId
    }))
    {
        await next();
    }
});

if (app.Environment.IsDevelopment())
{
    app.UseSwagger();
    app.UseSwaggerUI();
}

app.UseCors();
app.MapHealthChecks("/health/live", new HealthCheckOptions
{
    Predicate = _ => false
}).WithTags("health");
app.MapHealthChecks("/health/ready", new HealthCheckOptions
{
    Predicate = check => check.Tags.Contains("ready")
}).WithTags("health");

// Apply schema changes on startup; legacy databases are baselined by DatabaseInitializer.
using (var scope = app.Services.CreateScope())
{
    var dbContext = scope.ServiceProvider.GetRequiredService<OrderDbContext>();
    await DatabaseInitializer.MigrateAsync(dbContext, app.Logger);
}

// Endpoint 1: POST /orders - Tạo đơn hàng mới
app.MapPost("/orders", async (
    CreateOrderRequest request,
    HttpContext context,
    OrderDbContext db,
    ILogger<Program> logger) =>
{
    if (string.IsNullOrWhiteSpace(request.CustomerName) || request.Items is null || request.Items.Count == 0)
    {
        return Results.BadRequest(new { message = "Invalid order data. Customer name and items are required." });
    }

    if (request.Items.Any(item =>
            item is null ||
            string.IsNullOrWhiteSpace(item.ProductName) ||
            item.Quantity <= 0 ||
            item.UnitPrice < 0))
    {
        return Results.BadRequest(new
        {
            message = "Each item must have a product name, a positive quantity, and a non-negative unit price."
        });
    }

    decimal totalAmount;
    try
    {
        totalAmount = request.Items.Sum(item => item.Quantity * item.UnitPrice);
    }
    catch (OverflowException)
    {
        return Results.BadRequest(new { message = "The order total is too large." });
    }

    var orderEntity = new OrderEntity
    {
        CustomerName = request.CustomerName.Trim(),
        TotalAmount = totalAmount,
        Status = OrderStatus.Pending.ToString(),
        CreatedAt = DateTime.UtcNow,
        Items = request.Items.Select(i => new OrderItemEntity
        {
            ProductName = i.ProductName.Trim(),
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList()
    };

    var orderEvent = new OrderCreatedEvent(
        orderEntity.Id,
        orderEntity.CustomerName,
        orderEntity.TotalAmount,
        orderEntity.CreatedAt,
        CorrelationId.CreateOrNormalize(context.Request.Headers[CorrelationId.HttpHeaderName].FirstOrDefault())
    );

    await using (var transaction = await db.Database.BeginTransactionAsync())
    {
        db.Orders.Add(orderEntity);
        db.OutboxMessages.Add(new OutboxMessage
        {
            EventType = OrderEventTypes.OrderCreated,
            Payload = System.Text.Json.JsonSerializer.Serialize(orderEvent)
        });
        await db.SaveChangesAsync();
        await transaction.CommitAsync();
    }

    logger.LogInformation("Order created and queued for processing with ID: {OrderId}", orderEntity.Id);

    var response = new OrderResponse
    {
        Id = orderEntity.Id,
        CustomerName = orderEntity.CustomerName,
        TotalAmount = orderEntity.TotalAmount,
        Status = orderEntity.Status,
        CreatedAt = orderEntity.CreatedAt,
        Items = orderEntity.Items.Select(i => new OrderItemDto
        {
            ProductName = i.ProductName,
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList()
    };

    return Results.Created($"/orders/{response.Id}", response);
})
.WithName("CreateOrder");

// Endpoint 2: GET /orders - Lấy danh sách đơn hàng
app.MapGet("/orders", async (OrderDbContext db) =>
{
    var orders = await db.Orders
        .Include(o => o.Items)
        .OrderByDescending(o => o.CreatedAt)
        .Select(o => new OrderResponse
        {
            Id = o.Id,
            CustomerName = o.CustomerName,
            TotalAmount = o.TotalAmount,
            Status = o.Status,
            CreatedAt = o.CreatedAt,
            UpdatedAt = o.UpdatedAt,
            Items = o.Items.Select(i => new OrderItemDto
            {
                ProductName = i.ProductName,
                Quantity = i.Quantity,
                UnitPrice = i.UnitPrice
            }).ToList()
        })
        .ToListAsync();

    return Results.Ok(orders);
})
.WithName("GetOrders");

// Endpoint 3: GET /orders/{id} - Lấy chi tiết đơn hàng
app.MapGet("/orders/{id:guid}", async (Guid id, OrderDbContext db) =>
{
    var order = await db.Orders
        .Include(o => o.Items)
        .FirstOrDefaultAsync(o => o.Id == id);

    if (order == null)
    {
        return Results.NotFound(new { message = $"Order with ID {id} not found." });
    }

    var response = new OrderResponse
    {
        Id = order.Id,
        CustomerName = order.CustomerName,
        TotalAmount = order.TotalAmount,
        Status = order.Status,
        CreatedAt = order.CreatedAt,
        UpdatedAt = order.UpdatedAt,
        Items = order.Items.Select(i => new OrderItemDto
        {
            ProductName = i.ProductName,
            Quantity = i.Quantity,
            UnitPrice = i.UnitPrice
        }).ToList()
    };

    return Results.Ok(response);
})
.WithName("GetOrderById");

app.Run();

public partial class Program { }