require("dotenv").config();
const { connect, assertTopology, assertConsumerQueue } = require("../shared/rabbitmq");
const { consumeWithRetry } = require("../shared/consumerHelpers");
const { QUEUES, ROUTING_KEY_ORDER_CREATED } = require("../shared/topology");

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";
const QUEUE_NAME = QUEUES.notifications;
// Override with e.g. SIMULATED_FAIL_RATE=1 to reliably drive a message all
// the way to the dead-letter queue without editing code.
const FAIL_RATE = parseFloat(process.env.SIMULATED_FAIL_RATE ?? "0.3");

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function sendNotification(order) {
  await delay(300 + Math.random() * 700); // simulate provider latency

  // Simulated failure rate — this is what makes the retry/backoff logic in
  // shared/consumerHelpers.js actually do something visible.
  if (Math.random() < FAIL_RATE) {
    throw new Error("simulated provider timeout");
  }

  console.log(`✉️  notified ${order.customer} — order ${order.orderId} confirmed`);
}

async function main() {
  const { channel } = await connect(RABBITMQ_URL);
  await assertTopology(channel);
  await assertConsumerQueue(channel, QUEUE_NAME, ROUTING_KEY_ORDER_CREATED);

  console.log(`[notifications] waiting for orders on "${QUEUE_NAME}" (pid ${process.pid})`);
  consumeWithRetry(channel, QUEUE_NAME, sendNotification);
}

main().catch((err) => {
  console.error("[notifications] failed to start:", err);
  process.exit(1);
});
