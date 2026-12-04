const amqp = require('amqplib');
const mysql = require('mysql2/promise');
const { randomUUID } = require('crypto');

const EX = 'uni.events';
const DLX = 'uni.dlx';
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function connectMq() {
  let err;
  for (let i = 0; i < 20; i++) {
    try {
      const conn = await amqp.connect(process.env.AMQP_URL || 'amqp://guest:guest@127.0.0.1:5672');
      const ch = await conn.createChannel();
      await ch.assertExchange(EX, 'topic', { durable: true });
      await ch.assertExchange(DLX, 'topic', { durable: true });
      return ch;
    } catch (e) {
      err = e;
      await sleep(2000);
    }
  }
  throw err;
}

// Queue chinh + dead-letter queue (<queue>.dlq)
async function bindQueue(ch, queue, routingKey) {
  await ch.assertQueue(queue, {
    durable: true,
    arguments: { 'x-dead-letter-exchange': DLX, 'x-dead-letter-routing-key': queue },
  });
  await ch.assertQueue(queue + '.dlq', { durable: true });
  await ch.bindQueue(queue + '.dlq', DLX, queue);
  await ch.bindQueue(queue, EX, routingKey);
}

function pool(database) {
  return mysql.createPool({
    host: process.env.DB_HOST || '127.0.0.1',
    user: 'root',
    password: 'root',
    database,
    allowPublicKeyRetrieval: true,
  });
}

// Message chuan (canonical): buoc 5, 6 cua ho so
function envelope(type, correlationId, payload) {
  return {
    eventId: randomUUID(),
    type,
    version: 1,
    correlationId,
    timestamp: new Date().toISOString(),
    payload,
  };
}

function publish(ch, routingKey, msg) {
  ch.publish(EX, routingKey, Buffer.from(JSON.stringify(msg)), {
    persistent: true,
    contentType: 'application/json',
    messageId: msg.eventId,
    correlationId: msg.correlationId,
  });
}

module.exports = { EX, DLX, sleep, connectMq, bindQueue, pool, envelope, publish, randomUUID };
