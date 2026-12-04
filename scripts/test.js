const amqp = require('amqplib');
const mysql = require('mysql2/promise');
const { randomUUID } = require('crypto');
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const cfg = { host: '127.0.0.1', user: 'root', password: 'root', allowPublicKeyRetrieval: true };
const ok = [];
const check = (id, name, pass) => {
  console.log(`${pass ? 'ĐẠT ' : 'LỖI '}  ${id}  ${name}`);
  ok.push(pass);
};
const post = (b) => fetch('http://127.0.0.1:3001/registrations', {
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify(b),
});

(async () => {
  const fin = await mysql.createConnection({ ...cfg, database: 'finance_db' });
  const noti = await mysql.createConnection({ ...cfg, database: 'notification_db' });
  const conn = await amqp.connect('amqp://guest:guest@127.0.0.1:5672');
  const ch = await conn.createChannel();
  const dlq = async (q) => (await ch.checkQueue(q)).messageCount;

  let r = await post({ studentId: 'SV001', courseId: 'IT4001' });
  const body = await r.json();
  await sleep(2000);
  const [[t]] = await fin.query('SELECT * FROM tuitions WHERE registration_id=?', [body.registrationId]);
  const [[n]] = await noti.query('SELECT * FROM notifications WHERE tuition_id=?', [t?.id ?? null]);
  check('TC01', 'Đăng ký học phần -> học phí 1.500.000 VND -> thông báo thành công (SENT)',
    r.status === 201 && Number(t?.amount) === 1500000 && n?.status === 'SENT');

  r = await post({ studentId: 'SV001', courseId: 'IT4001' });
  check('TC02', 'Đăng ký trùng học phần bị từ chối (HTTP 409)', r.status === 409);

  await post({ studentId: 'SV001', courseId: 'IT4002' });
  r = await post({ studentId: 'SV002', courseId: 'IT4002' });
  check('TC03', 'Lớp hết chỗ bị từ chối (HTTP 409)', r.status === 409);

  const dup = {
    eventId: randomUUID(), type: 'CourseRegistered', version: 1,
    correlationId: randomUUID(), timestamp: new Date().toISOString(),
    payload: { registrationId: 9001, studentId: 'SV009', courseId: 'IT4001', credits: 3 },
  };
  for (let i = 0; i < 2; i++) {
    ch.publish('uni.events', 'registration.created', Buffer.from(JSON.stringify(dup)), { persistent: true });
  }
  await sleep(2000);
  const [[c]] = await fin.query('SELECT COUNT(*) c FROM tuitions WHERE registration_id=9001');
  check('TC04', 'Thông điệp trùng eventId chỉ tạo duy nhất 1 khoản học phí', c.c === 1);

  const before = await dlq('finance.registration.dlq');
  const bad = { ...dup, eventId: randomUUID(), payload: { ...dup.payload, registrationId: 9002, credits: -1 } };
  ch.publish('uni.events', 'registration.created', Buffer.from(JSON.stringify(bad)), { persistent: true });
  await sleep(1500);
  check('TC05', 'Dữ liệu sai (credits = -1) chuyển vào hàng đợi lỗi Tài chính (DLQ)', (await dlq('finance.registration.dlq')) === before + 1);

  const b2 = await dlq('notification.tuition.dlq');
  await post({ studentId: 'SV_BADMAIL', courseId: 'IT4003' });
  await sleep(7000);
  check('TC06', 'Gửi thông báo lỗi: thử lại 3 lần rồi chuyển vào hàng đợi lỗi Thông báo (DLQ)',
    (await dlq('notification.tuition.dlq')) === b2 + 1);

  const b3 = await dlq('finance.registration.dlq');
  ch.publish('uni.events', 'registration.created', Buffer.from('{khong phai json'), { persistent: true });
  await sleep(1500);
  check('TC07', 'Thông điệp hỏng (không phải JSON) chuyển vào hàng đợi lỗi Tài chính (DLQ)',
    (await dlq('finance.registration.dlq')) === b3 + 1);

  r = await post({ studentId: 'SV001' });
  const st400 = r.status;
  r = await post({ studentId: 'SV003', courseId: 'IT9999' });
  check('TC08', 'Thiếu trường -> HTTP 400; học phần không tồn tại -> HTTP 404', st400 === 400 && r.status === 404);

  check('TC10', 'Mã truy vết (correlationId) ở Tài chính khớp với Đào tạo trả về',
    t?.correlation_id === body.correlationId);

  console.log(`\nKết quả kiểm thử: ${ok.filter(Boolean).length}/${ok.length} ĐẠT`);
  await conn.close();
  await fin.end();
  await noti.end();
  process.exit(0);
})().catch((e) => {
  console.error('Lỗi khi chạy kiểm thử (hãy kiểm tra dịch vụ và hạ tầng đã chạy chưa):', e.message);
  process.exit(1);
});
