const express = require('express');
const { connectMq, pool, envelope, publish, randomUUID } = require('./common');

(async () => {
  const ch = await connectMq();
  const db = pool('academic_db');
  const app = express();
  app.use(express.json());

  app.post('/registrations', async (req, res) => {
    const { studentId, courseId } = req.body || {};
    if (!studentId || !courseId) return res.status(400).json({ error: 'MISSING_FIELDS' });

    const [[course]] = await db.query('SELECT * FROM courses WHERE course_id=?', [courseId]);
    if (!course) return res.status(404).json({ error: 'COURSE_NOT_FOUND' });

    const [[{ cnt }]] = await db.query(
      "SELECT COUNT(*) cnt FROM registrations WHERE course_id=? AND status='CONFIRMED'",
      [courseId]);
    if (cnt >= course.capacity) return res.status(409).json({ error: 'COURSE_FULL' });

    try {
      const [r] = await db.query(
        'INSERT INTO registrations(student_id,course_id) VALUES(?,?)',
        [studentId, courseId]);
      const correlationId = randomUUID();
      publish(ch, 'registration.created', envelope('CourseRegistered', correlationId, {
        registrationId: r.insertId, studentId, courseId, credits: course.credits,
      }));
      console.log(`[Đào tạo] Đã đăng ký học phần: maDangKy=${r.insertId}, sv=${studentId}, hp=${courseId}, correlationId=${correlationId}`);
      res.status(201).json({ registrationId: r.insertId, correlationId });
    } catch (e) {
      if (e.code === 'ER_DUP_ENTRY') return res.status(409).json({ error: 'ALREADY_REGISTERED' });
      console.error('[Đào tạo] Lỗi xử lý đăng ký:', e);
      res.status(500).json({ error: 'INTERNAL' });
    }
  });

  app.listen(3001, () => console.log('[Đào tạo] Dịch vụ đang chạy tại http://localhost:3001'));
})();
