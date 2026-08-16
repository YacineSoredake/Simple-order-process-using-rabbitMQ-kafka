require("dotenv").config();
const fs = require("fs");
const path = require("path");
const { createClient, ensureTopics } = require("../shared/kafka");
const { TOPICS, GROUPS } = require("../shared/topology");

const LOG_PATH = path.join(__dirname, "..", "data", "analytics.log");

async function main() {
  const kafka = createClient();
  await ensureTopics(kafka, [TOPICS.orders]);

  const consumer = kafka.consumer({ groupId: GROUPS.analytics });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPICS.orders, fromBeginning: true });

  console.log(`[analytics] group "${GROUPS.analytics}" waiting on "${TOPICS.orders}" (pid ${process.pid})`);

  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      const order = JSON.parse(message.value.toString());
      fs.mkdirSync(path.dirname(LOG_PATH), { recursive: true });
      fs.appendFileSync(
        LOG_PATH,
        JSON.stringify({ receivedAt: new Date().toISOString(), partition, ...order }) + "\n"
      );
      console.log(`📊 logged order ${order.orderId} for analytics (partition ${partition})`);
      await consumer.commitOffsets([
        { topic, partition, offset: (Number(message.offset) + 1).toString() },
      ]);
    },
  });
}

main().catch((err) => {
  console.error("[analytics] failed to start:", err);
  process.exit(1);
});
