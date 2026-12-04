# Tích hợp hệ thống — Academic → Finance → Notification

Mô hình thử nghiệm hướng sự kiện: sinh viên đăng ký học phần, Finance tự tạo khoản học phí, Notification gửi thông báo. Ba service Node.js độc lập, mỗi service một database MySQL, trao đổi qua RabbitMQ. Toàn bộ dữ liệu là giả lập.

## Yêu cầu

| Thành phần | Phiên bản | Ghi chú |
|---|---|---|
| Node.js | 18 trở lên | Cần `fetch` và `performance` có sẵn |
| Docker Desktop | Compose v2 | Chạy RabbitMQ và MySQL |
| Cổng trống | 3001, 3306, 5672, 15672 | API, MySQL, AMQP, giao diện RabbitMQ |

## Cấu trúc

```
├── docker-compose.yml
├── init.sql
├── package.json
├── src/
│   ├── common.js
│   ├── academic.js
│   ├── finance.js
│   └── notification.js
├── scripts/
│   ├── test.js
│   ├── load.js
│   └── replay-dlq.js
├── postman/
└── docs/diagrams/
```

## Cài đặt và chạy

```bash
npm install
docker compose up -d
```

Đợi MySQL sẵn sàng (khoảng 20–30 giây). Kiểm tra log đến dòng `ready for connections`:

```bash
docker compose logs mysql
```

Mở ba terminal, **Finance và Notification trước** (để tạo queue), Academic sau:

```bash
npm run finance
npm run notification
npm run academic
```

Terminal thứ tư:

```bash
npm run test:flow
```

Kết quả mong đợi: `Ket qua: 9/9 PASS` (TC01–TC08 và TC10). TC09 làm thủ công, xem mục dưới.

## RabbitMQ

Giao diện: http://localhost:15672 (guest / guest).

Bốn queue: `finance.registration`, `finance.registration.dlq`, `notification.tuition`, `notification.tuition.dlq`.

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

## Đo hiệu năng

```bash
node scripts/load.js 100 10
node scripts/load.js 500 50
node scripts/load.js 1000 100
```

Học phần đo tải là `IT9000`. Mỗi lần chạy dùng mã sinh viên ngẫu nhiên. Cuối lần chạy in đối soát `dang_ky`, `hoc_phi`, `da_bao` — ba số phải bằng nhau.

PF04: mở thêm một terminal `npm run finance` rồi lặp lại `node scripts/load.js 500 50`.

## TC09 — Finance dừng rồi chạy lại

1. Finance và Notification đã chạy ít nhất một lần.
2. Tắt Finance (Ctrl+C).
3. Gửi đăng ký mới, nhận 201:

```bash
curl -X POST http://localhost:3001/registrations -H "Content-Type: application/json" -d "{\"studentId\":\"SV100\",\"courseId\":\"IT4001\"}"
```

4. `finance.registration` có 1 message chờ.
5. Bật lại `npm run finance`. Log hiện `TuitionCreated`, Notification hiện `SENT`.

## Xử lý DLQ

```bash
node scripts/replay-dlq.js notification.tuition.dlq tuition.created
```

Message payload sai (TC05) sẽ vào DLQ lần nữa. Sửa dữ liệu ở nguồn, không phát lại.

Ca TC06 dùng `SV_BADMAIL` nên luôn lỗi. Tái hiện sự cố khắc phục được:

1. Dừng Notification. PowerShell: `$env:MAIL_DOWN="1"; npm run notification`
2. Đăng ký `SV010` / `IT4003`, đợi khoảng 7 giây: status `FAILED`, message vào `notification.tuition.dlq`.
3. Dừng Notification, chạy lại không đặt `MAIL_DOWN`.
4. `node scripts/replay-dlq.js notification.tuition.dlq tuition.created`
5. Thông báo `SV010` chuyển `SENT`, DLQ về 0.

## Chạy lại từ đầu

Bộ test dùng dữ liệu cố định. Trước mỗi lần `npm run test:flow`:

```bash
docker compose down -v
docker compose up -d
```

Đợi MySQL khởi tạo, rồi chạy lại ba service.

## Biến môi trường

| Biến | Dùng ở | Mặc định |
|---|---|---|
| `AMQP_URL` | Ba service, replay-dlq | `amqp://guest:guest@localhost:5672` |
| `DB_HOST` | Ba service | `localhost` |
| `PRICE_PER_CREDIT` | Finance | `500000` |
| `COURSE` | load.js | `IT9000` |
| `MAIL_DOWN` | Notification | Không đặt. Đặt `1` để giả lập gửi thư hỏng |

## API

`POST /registrations`

```json
{ "studentId": "SV001", "courseId": "IT4001" }
```

| Mã | Lỗi | Điều kiện |
|---|---|---|
| 201 | — | Đăng ký thành công, đã phát sự kiện |
| 400 | `MISSING_FIELDS` | Thiếu `studentId` hoặc `courseId` |
| 404 | `COURSE_NOT_FOUND` | Học phần không có |
| 409 | `COURSE_FULL` | Hết chỗ |
| 409 | `ALREADY_REGISTERED` | Đăng ký trùng |
| 500 | `INTERNAL` | Lỗi khi lưu hoặc phát sự kiện |

Học phí = số tín chỉ × 500.000 VND. `IT4001` (3 tín chỉ) = 1.500.000.

## Luồng sự kiện

```
POST /registrations
  → Academic ghi academic_db, phát registration.created
  → Finance loại trùng, ghi finance_db, phát tuition.created
  → Notification gửi (giả lập), ghi notification_db
     thất bại 3 lần (1s, 2s, 3s) thì FAILED và chuyển DLQ
```

Message chuẩn:

```json
{
  "eventId": "uuid",
  "type": "CourseRegistered",
  "version": 1,
  "correlationId": "uuid",
  "timestamp": "2026-11-29T10:00:00.000Z",
  "payload": { "registrationId": 1, "studentId": "SV001", "courseId": "IT4001", "credits": 3 }
}
```

## Đối soát SQL

```sql
SELECT COUNT(*) AS sai_tien FROM finance_db.tuitions
WHERE course_id='IT9000' AND amount <> 3*500000;

SELECT
  (SELECT COUNT(*) FROM academic_db.registrations WHERE course_id='IT9000') AS dang_ky,
  (SELECT COUNT(*) FROM finance_db.tuitions WHERE course_id='IT9000') AS hoc_phi,
  (SELECT COUNT(*) FROM notification_db.notifications n
   JOIN finance_db.tuitions t ON n.tuition_id=t.id
   WHERE t.course_id='IT9000' AND n.status='SENT') AS da_bao;
```

Đăng ký chưa có học phí sau 5 phút:

```sql
SELECT r.id, r.student_id, r.course_id, r.created_at
FROM academic_db.registrations r
LEFT JOIN finance_db.tuitions t ON t.registration_id = r.id
WHERE t.id IS NULL AND r.created_at < NOW() - INTERVAL 5 MINUTE;
```

## Sao lưu

```bash
docker compose exec mysql mysqldump -uroot -proot --databases academic_db finance_db notification_db > backup.sql
docker compose exec -T mysql mysql -uroot -proot < backup.sql
```

Tài khoản `root` / `guest` chỉ dùng cho demo trên máy cá nhân.
