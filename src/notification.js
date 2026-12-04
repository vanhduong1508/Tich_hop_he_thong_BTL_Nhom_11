const { connectMq, bindQueue, pool, sleep } = require('./common');

// Gia lap gui email. Loi khi: studentId = SV_BADMAIL (TC06, luon loi)
// hoac MAIL_DOWN=1 (gia lap dich vu gui thu hong)
async function sendMail(p) {
  if (process.env.MAIL_DOWN === '1' || p.studentId === 'SV_BADMAIL') {
    throw new Error('SMTP_UNREACHABLE');
  }
}

(async () => {
  const ch = await connectMq();
  const db = pool('notification_db');
  await bindQueue(ch, 'notification.tuition', 'tuition.created');
  ch.prefetch(5);

  async function handle(m) {
    let msg;
    try { msg = JSON.parse(m.content.toString()); }
    catch {
      console.error('[Thông báo] Thông điệp hỏng (không phải JSON) -> chuyển vào hàng đợi lỗi (DLQ)');
      return ch.nack(m, false, false);
    }

    const p = msg.payload || {};
    if (!p.tuitionId || !p.studentId) {
      console.error(`[Thông báo] Dữ liệu không hợp lệ (eventId=${msg.eventId}) -> chuyển vào hàng đợi lỗi (DLQ)`);
      return ch.nack(m, false, false);
    }

    const [[ex]] = await db.query('SELECT status FROM notifications WHERE tuition_id=?', [p.tuitionId]);
    if (ex && ex.status === 'SENT') {
      console.log(`[Thông báo] Khoản học phí đã được gửi (maHocPhi=${p.tuitionId}) -> bỏ qua`);
      return ch.ack(m);
    }

    const text = `Bạn đã đăng ký học phần ${p.courseId}. Học phí: ${p.amount} VND`;
    for (let i = 1; i <= 3; i++) {
      try {
        await sendMail(p);
        await db.query(
          `INSERT INTO notifications(tuition_id,student_id,message,status) VALUES(?,?,?,'SENT')
           ON DUPLICATE KEY UPDATE status='SENT', message=VALUES(message)`,
          [p.tuitionId, p.studentId, text]);
        console.log(`[Thông báo] Đã gửi thành công tới sinh viên ${p.studentId}, correlationId=${msg.correlationId}`);
        return ch.ack(m);
      } catch (e) {
        console.warn(`[Thông báo] Gửi thất bại lần ${i}/3: ${e.message}`);
        await sleep(1000 * i);
      }
    }
    await db.query(
      'INSERT IGNORE INTO notifications(tuition_id,student_id,message,status) VALUES(?,?,?,?)',
      [p.tuitionId, p.studentId, text, 'FAILED']);
    console.error(`[Thông báo] Hết lượt thử lại, chuyển vào hàng đợi lỗi (DLQ), correlationId=${msg.correlationId}`);
    ch.nack(m, false, false);
  }

  ch.consume('notification.tuition', async (m) => {
    if (!m) return;
    try {
      await handle(m);
    } catch (e) {
      console.error('[Thông báo] Lỗi tạm thời, đưa lại vào hàng đợi sau 2 giây:', e.message);
      await sleep(2000);
      ch.nack(m, false, true);
    }
  });
  console.log('[Thông báo] Đang lắng nghe sự kiện tạo học phí (tuition.created)...');
})();
