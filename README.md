# Hệ thống xử lý đơn hàng phân tán

Dự án minh họa xử lý đơn hàng trên .NET 10, gồm ASP.NET Core Minimal API, PostgreSQL, RabbitMQ, worker chạy nền, dịch vụ thông báo SignalR và ứng dụng web cho khách hàng.

## Chạy bằng Docker Compose

Yêu cầu: Docker Desktop có hỗ trợ Docker Compose.

Lần đầu chạy, tạo file cấu hình local từ mẫu và thay các mật khẩu placeholder:

```powershell
Copy-Item .env.example .env
```

`.env` được Git bỏ qua; không commit mật khẩu thật. Sau đó mở PowerShell tại thư mục gốc và chạy:

```powershell
docker compose up --build
```

Mở ứng dụng khách tại <http://localhost:5003>. Order API chạy tại <http://localhost:5000>, SignalR sử dụng đường dẫn `/orderHub` trên cổng `5002`, và RabbitMQ Management chạy tại <http://localhost:15672>.

Image của Order API và Worker cài thêm `libgssapi-krb5-2` để driver PostgreSQL có thể nạp thư viện GSSAPI trong môi trường Linux.

Giá trị mật khẩu trong `.env.example` chỉ là placeholder cần thay trước khi chạy. Compose yêu cầu có `POSTGRES_PASSWORD` và `RABBITMQ_PASSWORD`; các service nhận connection string và thông tin broker từ environment, không lưu mật khẩu trong `appsettings.json`.

| Biến | Giá trị mặc định |
| --- | --- |
| `POSTGRES_DB` | `order_db` |
| `POSTGRES_USER` | `postgres` |
| `POSTGRES_PASSWORD` | đặt trong `.env` |
| `RABBITMQ_USER` | `orderapp` |
| `RABBITMQ_PASSWORD` | đặt trong `.env` |
| `ORDER_MAX_AMOUNT` | `100000000` VND |
| `ORDER_API_PORT` | `5000` |
| `NOTIFICATION_PORT` | `5002` |
| `ORDER_CLIENT_PORT` | `5003` |
| `RABBITMQ_PORT` | `5672` |
| `RABBITMQ_MANAGEMENT_PORT` | `15672` |
| `POSTGRES_PORT` | `5432` |

Lệnh `docker compose down` dừng và xóa các container nhưng giữ lại volume PostgreSQL. Lệnh `docker compose down -v` cũng xóa dữ liệu trong volume đó.

Các container dùng chính sách `restart: unless-stopped`: Docker tự khởi động lại container nếu tiến trình bị dừng bất ngờ và khởi động lại sau khi Docker daemon chạy lại. Container đã được dừng chủ động bằng `docker compose stop` sẽ không tự chạy lại cho đến khi dùng `docker compose start`.

API cung cấp `/health/live` và `/health/ready` (readiness kiểm tra PostgreSQL); Notification Service cung cấp `/health/live` và `/health/ready` (readiness kiểm tra PostgreSQL và consumer RabbitMQ); Client cung cấp `/health/live`. Compose dùng các endpoint này để theo dõi các ứng dụng web và kiểm tra tiến trình Worker riêng.

## Các service và luồng xử lý

1. Ứng dụng khách gửi `POST /orders` đến Order API.
2. API kiểm tra dữ liệu, sau đó lưu đơn hàng ở trạng thái `Pending` cùng event trong outbox bằng một transaction cơ sở dữ liệu.
3. Order Worker nhận event và cập nhật đơn hàng từ `Pending` sang `Processing`. Sau thời gian xử lý mô phỏng, đơn có tổng tiền vượt `ORDER_MAX_AMOUNT` sẽ chuyển sang `Failed`; các đơn còn lại chuyển sang `Completed`. Đơn có dữ liệu đã lưu không hợp lệ hoặc trạng thái không được hỗ trợ cũng chuyển sang `Failed`.
4. Worker ghi thay đổi trạng thái và event tương ứng vào outbox trong cùng transaction. Outbox publisher của API gửi các event đang chờ vào RabbitMQ và thử lại khi broker tạm thời gián đoạn.
5. Notification Service chuyển tiếp event trạng thái đến các client SignalR đang theo dõi đơn hàng. Giao diện client cập nhật trạng thái theo thời gian thực; thư viện SignalR JavaScript 10.0.0 được phục vụ từ `wwwroot` nên trình duyệt không cần tải thư viện từ CDN. Giấy phép MIT đi kèm thư viện tại `src/Order.Client/wwwroot/lib/microsoft-signalr/LICENSE.txt`.

Outbox giúp hệ thống có thể tiếp tục gửi event khi RabbitMQ tạm thời không hoạt động. Cơ chế gửi là **at-least-once**: nếu tiến trình dừng sau khi RabbitMQ xác nhận event nhưng trước khi outbox được đánh dấu đã gửi, event có thể được gửi lặp lại. Vì vậy, consumer nên xử lý được trường hợp nhận event trùng.

Worker lưu ID message đã xử lý trong PostgreSQL cùng transaction cập nhật trạng thái cuối và outbox, để bỏ qua message đơn hàng được giao lại. Notification Service cũng lưu ID event trạng thái sau khi gửi SignalR thành công để bỏ qua event được giao lại. Nếu tiến trình dừng giữa lúc gửi SignalR và lưu ID, client vẫn có thể nhận event lặp; hệ thống dùng giao nhận at-least-once, không cam kết exactly-once.

Khi xử lý message gặp lỗi tạm thời, consumer thử lại tối đa 3 lần, cách nhau 5 giây; message vẫn lỗi sau các lần thử sẽ được đưa vào dead-letter queue. Message sai định dạng cũng được chuyển thẳng vào dead-letter queue để không bị bỏ mất âm thầm. Các queue là `order.created.dead-letter.queue` và `order.status.changed.dead-letter.queue`; cần kiểm tra và xử lý thủ công message ở đây. RabbitMQ automatic recovery được bật cho các service; API outbox và các consumer cũng thử kết nối lại khi broker tạm thời không sẵn sàng. Các service .NET xuất log dạng JSON ra console.

Order API nhận correlation ID dạng GUID qua header `X-Correlation-ID`; nếu header thiếu hoặc không hợp lệ, API tạo ID mới. ID được trả lại trong response header, lưu trong event outbox, truyền qua RabbitMQ headers và payload sự kiện trạng thái, rồi được đưa vào structured log scope của API, Worker và Notification Service. Có thể dùng cùng ID để lọc log và theo dõi một request qua các service.

Giới hạn mặc định là 100.000.000 VND; có thể thay đổi bằng biến môi trường `ORDER_MAX_AMOUNT` hoặc cấu hình `OrderProcessing:MaxOrderAmount` của Worker. Đơn có tổng tiền đúng bằng giới hạn vẫn được chấp nhận; chỉ đơn vượt giới hạn mới thất bại theo quy tắc này.

Order API cung cấp các endpoint:

- `POST /orders`
- `GET /orders`
- `GET /orders/{id}`

Giao diện dùng `GET /orders/{id}` khi mở **Xem chi tiết** để tải trạng thái và các sản phẩm của đơn. Một đơn có thể chứa nhiều sản phẩm; các sản phẩm đã thêm sẽ được gửi cùng nhau khi tạo đơn.

## Build và kiểm thử

Chạy các lệnh sau từ thư mục gốc:

```powershell
dotnet restore DistributedOrderSystem.slnx
dotnet build DistributedOrderSystem.slnx --no-restore
dotnet test DistributedOrderSystem.slnx --no-build
docker compose config
docker compose build
```

Test project `tests/Order.API.Tests` dùng SQLite in-memory riêng cho từng test, không ghi vào PostgreSQL của Compose. Các test bao phủ validation, tạo đơn và lưu outbox, tra cứu danh sách/chi tiết, cùng phản hồi 404. Smoke test PowerShell kiểm tra luồng giữa các service đang chạy.

Schema PostgreSQL được quản lý bằng EF Core migrations trong `src/Order.Persistence/Migrations`; Order API tự áp dụng migration khi khởi động. Database cũ có đủ schema hiện tại sẽ được đánh dấu ở migration nền để giữ nguyên dữ liệu; schema cũ thiếu bảng hoặc cột cần thiết sẽ làm API báo lỗi rõ ràng thay vì tự tạo đè lên database. Sao lưu database trước khi triển khai thay đổi schema.

Tạo migration cho thay đổi model mới bằng lệnh sau từ thư mục gốc:

```powershell
dotnet ef migrations add <MigrationName> --project src/Order.Persistence/Order.Persistence.csproj --startup-project src/Order.API/Order.API.csproj --context OrderDbContext --output-dir Migrations
```

Để kiểm thử toàn luồng, khởi chạy Compose, tạo một đơn hợp lệ trên giao diện web, rồi xác nhận trạng thái chuyển đến `Completed` và nhận được thông báo `Processing` cùng `Completed`. Smoke test cũng xác nhận đơn vượt `ORDER_MAX_AMOUNT` chuyển sang `Failed`; nếu đổi ngưỡng, truyền cùng giá trị vào `-MaximumOrderAmount`. Để kiểm tra khả năng phục hồi, tạm dừng RabbitMQ, tạo đơn (API vẫn lưu đơn), sau đó khởi động lại RabbitMQ và xác nhận đơn được xử lý hoàn tất.

Có thể chạy smoke test cho API từ thư mục gốc:

```powershell
.\tests\SmokeTest.ps1
```

Để smoke test đồng thời tạm dừng và khởi động lại service RabbitMQ trong Compose:

```powershell
.\tests\SmokeTest.ps1 -TestRabbitMqRecovery
```

Để kiểm tra chính sách tự khởi động container, script sẽ dừng tiến trình Worker rồi xác nhận Docker tự khởi động lại container và Worker xử lý được đơn mới:

```powershell
.\tests\SmokeTest.ps1 -TestContainerRestart
```

Mỗi service .NET có thể chạy độc lập đều có Dockerfile riêng ở thư mục gốc: `Dockerfile.api`, `Dockerfile.worker`, `Dockerfile.notification` và `Dockerfile.client`.
