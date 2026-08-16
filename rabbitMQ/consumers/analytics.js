require("dotenv").config();
const fs = require("fs");
const path = require("path");
const { connect, assertTopology, assertConsumerQueue } = require("../shared/rabbitmq");
const { consumeWithRetry } = require("../shared/consumerHelpers");
const { QUEUES, ROUTING_KEY_ORDER_CREATED } = require("../shared/topology");

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";
const QUEUE_NAME = QUEUES.analytics;
const LOG_PATH = path.join(__dirname, "..", "data", "analytics.log");

async function logEvent(order) {
  fs.mkdirSync(path.dirname(LOG_PATH), { recursive: true });
  const line = JSON.stringify({ receivedAt: new Date().toISOString(), ...order });
  fs.appendFileSync(LOG_PATH, line + "\n");
  console.log(`📊 logged order ${order.orderId} for analytics`);
}

async function main() {
  const { channel } = await connect(RABBITMQ_URL);
  await assertTopology(channel);
  await assertConsumerQueue(channel, QUEUE_NAME, ROUTING_KEY_ORDER_CREATED);

  console.log(`[analytics] waiting for orders on "${QUEUE_NAME}" (pid ${process.pid})`);
  consumeWithRetry(channel, QUEUE_NAME, logEvent);
}

main().catch((err) => {
  console.error("[analytics] failed to start:", err);
  process.exit(1);
});
