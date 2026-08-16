require("dotenv").config();
const path = require("path");
const { createClient, ensureTopics } = require("../shared/kafka");
const { loadJSON, saveJSON } = require("../shared/store");
const { TOPICS, GROUPS } = require("../shared/topology");

const DB_PATH = path.join(__dirname, "..", "data", "inventory.json");

function loadDB() {
  return loadJSON(DB_PATH, { stock: {}, processedOrderIds: [] });
}

async function decrementStock(order) {
  const db = loadDB();

  // Idempotency check. Kafka gives at-least-once delivery by default: if
  // this process dies after writing but before its offset commit lands,
  // the broker replays from the last COMMITTED offset on restart — which
  // can mean several messages come back, not just one, unlike RabbitMQ's
  // single unacked message. Without this check that's a double-decrement
  // for every message that gets replayed. Kill -9 this process mid-run to
  // see it happen (and see this guard catch it on the redelivery).
  if (db.processedOrderIds.includes(order.orderId)) {
    console.log(`📦 order ${order.orderId} already processed — skipping duplicate delivery`);
    return;
  }

  for (const item of order.items) {
    const current = db.stock[item.sku] ?? 50;
    db.stock[item.sku] = current - (item.qty || 1);
  }
  db.processedOrderIds.push(order.orderId);
  saveJSON(DB_PATH, db);

  console.log(`📦 stock updated for order ${order.orderId}:`, db.stock);
}

async function main() {
  const kafka = createClient();
  await ensureTopics(kafka, [TOPICS.orders]);

  const consumer = kafka.consumer({ groupId: GROUPS.inventory });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPICS.orders, fromBeginning: true });

  console.log(`[inventory] group "${GROUPS.inventory}" waiting on "${TOPICS.orders}" (pid ${process.pid})`);

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      await decrementStock(order); // no retry/DLQ wrapper on purpose — see README
      await consumer.commitOffsets([
        { topic, partition, offset: (Number(message.offset) + 1).toString() },
      ]);
    },
  });
}

main().catch((err) => {
  console.error("[inventory] failed to start:", err);
  process.exit(1);
});
