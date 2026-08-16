require("dotenv").config();
const path = require("path");
const { connect, assertTopology, assertConsumerQueue } = require("../shared/rabbitmq");
const { consumeWithRetry } = require("../shared/consumerHelpers");
const { loadJSON, saveJSON } = require("../shared/store");
const { QUEUES, ROUTING_KEY_ORDER_CREATED } = require("../shared/topology");

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";
const QUEUE_NAME = QUEUES.inventory;
const DB_PATH = path.join(__dirname, "..", "data", "inventory.json");

function loadDB() {
  return loadJSON(DB_PATH, { stock: {}, processedOrderIds: [] });
}

async function decrementStock(order) {
  const db = loadDB();

  // Idempotency check. RabbitMQ guarantees at-least-once delivery, not
  // exactly-once: if this process dies after writing but before acking,
  // the same message comes back. Without this check you'd double-decrement
  // stock for one real order. Kill -9 this process mid-run to see it happen
  // (and see this guard catch it on the redelivery).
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
  const { channel } = await connect(RABBITMQ_URL);
  await assertTopology(channel);
  await assertConsumerQueue(channel, QUEUE_NAME, ROUTING_KEY_ORDER_CREATED);

  console.log(`[inventory] waiting for orders on "${QUEUE_NAME}" (pid ${process.pid})`);
  consumeWithRetry(channel, QUEUE_NAME, decrementStock);
}

main().catch((err) => {
  console.error("[inventory] failed to start:", err);
  process.exit(1);
});
