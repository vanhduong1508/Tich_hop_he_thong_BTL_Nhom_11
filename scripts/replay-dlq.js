// node scripts/replay-dlq.js <ten-dlq> <routing-key>
// vi du: node scripts/replay-dlq.js notification.tuition.dlq tuition.created
const amqp = require('amqplib');

(async () => {
  const [q, rk] = process.argv.slice(2);
  if (!q || !rk) {
    console.error('Cách dùng: node scripts/replay-dlq.js <tên-DLQ> <routing-key>');
    process.exit(1);
  }
  const conn = await amqp.connect(process.env.AMQP_URL || 'amqp://guest:guest@127.0.0.1:5672');
  const ch = await conn.createChannel();
  let n = 0;
  while (true) {
    const m = await ch.get(q, { noAck: false });
    if (!m) break;
    ch.publish('uni.events', rk, m.content, { persistent: true, contentType: 'application/json' });
    ch.ack(m);
    n++;
  }
  console.log(`Đã phát lại ${n} thông điệp từ ${q} -> ${rk}`);
  await ch.close();
  await conn.close();
})().catch((e) => {
  console.error('Lỗi khi phát lại từ DLQ:', e.message);
  process.exit(1);
});
