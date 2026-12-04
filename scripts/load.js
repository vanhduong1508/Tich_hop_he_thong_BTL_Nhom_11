// Do tai: node scripts/load.js <N dang ky> <C dong thoi>   vi du: node scripts/load.js 500 50
// Yeu cau Node 18+ (fetch, performance co san). Hoc phan IT9000 co 100000 cho.
const mysql = require('mysql2/promise');

const N = Number(process.argv[2] || 200);
const C = Number(process.argv[3] || 20);
const COURSE = process.env.COURSE || 'IT9000';
const RUN = Math.random().toString(36).slice(2, 5);
const TIMEOUT_MS = 60000;
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const now = () => performance.now();
const pct = (arr, p) => {
  if (!arr.length) return NaN;
  const s = [...arr].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.ceil((p / 100) * s.length) - 1)];
};
const f = (x) => (Number.isFinite(x) ? x.toFixed(0) : 'n/a');

(async () => {
  if (N > 9999) throw new Error('N tối đa 9999 (mã sinh viên tối đa 10 ký tự)');
  const db = await mysql.createConnection({ host: '127.0.0.1', user: 'root', password: 'root', allowPublicKeyRetrieval: true });
  const sid = (i) => `L${RUN}${String(i).padStart(4, '0')}`;
  const sentAt = new Map();
  const postMs = [];
  const e2e = new Map();
  const status = {};
  let next = 0;
  let tSendEnd = null;
  let tLast = null;

  const T0 = now();
  async function worker() {
    while (true) {
      const i = next++;
      if (i >= N) return;
      const studentId = sid(i);
      const t = now();
      sentAt.set(studentId, t);
      try {
        const r = await fetch('http://127.0.0.1:3001/registrations', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ studentId, courseId: COURSE }),
        });
        status[r.status] = (status[r.status] || 0) + 1;
        if (r.status === 201) postMs.push(now() - t);
        else sentAt.delete(studentId);
        await r.text();
      } catch (e) {
        status.ERR = (status.ERR || 0) + 1;
        sentAt.delete(studentId);
      }
    }
  }
  Promise.all(Array.from({ length: C }, worker)).then(() => { tSendEnd = now(); });

  while (true) {
    const [rows] = await db.query(
      "SELECT student_id FROM notification_db.notifications WHERE status='SENT' AND student_id LIKE ?",
      [`L${RUN}%`]);
    const t = now();
    for (const { student_id } of rows) {
      if (!e2e.has(student_id) && sentAt.has(student_id)) {
        e2e.set(student_id, t - sentAt.get(student_id));
        tLast = t;
      }
    }
    if (tSendEnd !== null && (e2e.size >= postMs.length || t - tSendEnd > TIMEOUT_MS)) break;
    await sleep(200);
  }

  const [[rec]] = await db.query(
    `SELECT (SELECT COUNT(*) FROM academic_db.registrations WHERE student_id LIKE ?) AS dang_ky,
            (SELECT COUNT(*) FROM finance_db.tuitions WHERE student_id LIKE ?) AS hoc_phi,
            (SELECT COUNT(*) FROM notification_db.notifications
             WHERE student_id LIKE ? AND status='SENT') AS da_bao`,
    Array(3).fill(`L${RUN}%`));

  const e = [...e2e.values()];
  const sendSec = (tSendEnd - T0) / 1000;
  const doneSec = ((tLast ?? now()) - T0) / 1000;
  console.log(`\n=== Đo tải: N=${N}, đồng thời C=${C}, học phần=${COURSE}, mã lượt=${RUN} ===`);
  console.log('Mã HTTP trả về          :', JSON.stringify(status));
  console.log(`Gửi xong sau            : ${f(sendSec * 1000)} ms (${(postMs.length / sendSec).toFixed(1)} yêu cầu/giây)`);
  console.log(`Độ trễ POST p50/95/99/max: ${f(pct(postMs, 50))} / ${f(pct(postMs, 95))} / ${f(pct(postMs, 99))} / ${f(Math.max(...postMs, 0))} ms`);
  console.log(`Độ trễ E2E  p50/95/99/max: ${f(pct(e, 50))} / ${f(pct(e, 95))} / ${f(pct(e, 99))} / ${f(Math.max(...e, 0))} ms`);
  console.log(`Hoàn tất ${e2e.size}/${postMs.length} thông báo sau ${doneSec.toFixed(1)} giây (${(e2e.size / doneSec).toFixed(1)} thông điệp/giây)`);
  console.log(`Đối soát dữ liệu        : đăng_ký=${rec.dang_ky}, học_phí=${rec.hoc_phi}, đã_báo=${rec.da_bao}`);
  await db.end();
  process.exit(0);
})().catch((e) => {
  console.error('Lỗi khi đo tải (hãy kiểm tra dịch vụ Đào tạo và cơ sở dữ liệu đã chạy chưa):', e.message);
  process.exit(1);
});
