var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.Logging.AddJsonConsole();
builder.Services.AddHealthChecks();
var orderApiUrl = builder.Configuration["Services:OrderApiUrl"];
var notificationHubUrl = builder.Configuration["Services:NotificationHubUrl"];
if (string.IsNullOrWhiteSpace(orderApiUrl) || string.IsNullOrWhiteSpace(notificationHubUrl))
{
    throw new InvalidOperationException("Services:OrderApiUrl and Services:NotificationHubUrl must be configured.");
}

var app = builder.Build();

app.UseDefaultFiles();
app.UseStaticFiles();

app.MapGet("/config", () => new
{
    OrderApiUrl = orderApiUrl,
    NotificationHubUrl = notificationHubUrl
});
app.MapHealthChecks("/health/live");

app.MapFallbackToFile("index.html");

app.Run();
