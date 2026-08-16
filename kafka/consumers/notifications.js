require("dotenv").config();
const { createClient, ensureTopics } = require("../shared/kafka");
const { runWithRetry, delay } = require("../shared/consumerHelpers");
const { TOPICS, GROUPS } = require("../shared/topology");

// Override with e.g. SIMULATED_FAIL_RATE=1 to reliably drive a message all
// the way to the DLQ without editing code.
const FAIL_RATE = parseFloat(process.env.SIMULATED_FAIL_RATE ?? "0.3");

async function sendNotification(order) {
  await delay(300 + Math.random() * 700); // simulate provider latency

  if (Math.random() < FAIL_RATE) {
    throw new Error("simulated provider timeout");
  }

  console.log(`✉️  notified ${order.customer} — order ${order.orderId} confirmed`);
}

async function main() {
  const kafka = createClient();
  await ensureTopics(kafka, [TOPICS.orders, TOPICS.notificationsRetry, TOPICS.dlq]);

  const consumer = kafka.consumer({ groupId: GROUPS.notifications });
  const producer = kafka.producer();

  await consumer.connect();
  await producer.connect();

  // Subscribed to both the main topic AND its own retry topic — a message
  // that gets retried comes back around through this same consumer group.
  await consumer.subscribe({ topic: TOPICS.orders, fromBeginning: true });
  await consumer.subscribe({ topic: TOPICS.notificationsRetry, fromBeginning: true });

  console.log(
    `[notifications] group "${GROUPS.notifications}" waiting on "${TOPICS.orders}" + "${TOPICS.notificationsRetry}" (pid ${process.pid})`
  );

  await runWithRetry({
    consumer,
    producer,
    label: "notifications",
    retryTopic: TOPICS.notificationsRetry,
    dlqTopic: TOPICS.dlq,
    handler: sendNotification,
  });
}

main().catch((err) => {
  console.error("[notifications] failed to start:", err);
  process.exit(1);
});
