const { connectMq, bindQueue, pool, envelope, publish, sleep } = require('./common');
const PRICE = Number(process.env.PRICE_PER_CREDIT || 500000);

(async () => {
  const ch = await connectMq();
  const db = pool('finance_db');
  await bindQueue(ch, 'finance.registration', 'registration.created');
  ch.prefetch(10);

  ch.consume('finance.registration', async (m) => {
    if (!m) return;
    let msg;
    try { msg = JSON.parse(m.content.toString()); }
    catch {
      console.error('[Tài chính] Thông điệp hỏng (không phải JSON) -> chuyển vào hàng đợi lỗi (DLQ)');
      return ch.nack(m, false, false);
    }

    const p = msg.payload || {};
    if (!Number.isInteger(p.credits) || p.credits <= 0 || !p.registrationId) {
      console.error(`[Tài chính] Dữ liệu không hợp lệ (eventId=${msg.eventId}) -> chuyển vào hàng đợi lỗi (DLQ)`);
      return ch.nack(m, false, false);
    }

    const conn = await db.getConnection();
    try {
      await conn.beginTransaction();
      const [ins] = await conn.query(
        'INSERT IGNORE INTO processed_events(event_id) VALUES(?)', [msg.eventId]);
      if (ins.affectedRows === 0) {
        await conn.rollback();
        console.log(`[Tài chính] Sự kiện bị trùng (eventId=${msg.eventId}) -> bỏ qua`);
        return ch.ack(m);
      }
      const amount = p.credits * PRICE;
      const [t] = await conn.query(
        `INSERT INTO tuitions(registration_id,student_id,course_id,amount,correlation_id)
         VALUES(?,?,?,?,?)`,
        [p.registrationId, p.studentId, p.courseId, amount, msg.correlationId]);
      await conn.commit();

      publish(ch, 'tuition.created', envelope('TuitionCreated', msg.correlationId, {
        tuitionId: t.insertId, registrationId: p.registrationId,
        studentId: p.studentId, courseId: p.courseId, amount,
      }));
      console.log(`[Tài chính] Đã tạo khoản học phí: maHocPhi=${t.insertId}, soTien=${amount} VND, correlationId=${msg.correlationId}`);
      ch.ack(m);
    } catch (e) {
      await conn.rollback().catch(() => {});
      console.error('[Tài chính] Lỗi tạm thời, đưa lại vào hàng đợi sau 2 giây:', e.message);
      await sleep(2000);
      ch.nack(m, false, true);
    } finally {
      conn.release();
    }
  });
  console.log('[Tài chính] Đang lắng nghe sự kiện đăng ký học phần (registration.created)...');
})();
