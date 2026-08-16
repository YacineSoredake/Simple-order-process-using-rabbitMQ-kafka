const { Kafka } = require("kafkajs");
const { CLIENT_ID, BROKERS } = require("./topology");

function createClient() {
  return new Kafka({ clientId: CLIENT_ID, brokers: BROKERS });
}

// Kafka's topic auto-creation only reliably triggers from a PRODUCE request,
// not from a consumer's subscribe (metadata requests from consumers don't
// ask the broker to auto-create by default). So — same as the RabbitMQ
// version declaring its own exchange/queues on startup — every service here
// calls this first, idempotently, regardless of which one happens to start
// first. createTopics resolves `false` for a topic that already exists; it
// does not throw, so this is safe to call from every service every time.
async function ensureTopics(kafka, topics) {
  const admin = kafka.admin();
  await admin.connect();
  try {
    await admin.createTopics({
      waitForLeaders: true,
      topics: topics.map((topic) => ({
        topic,
        numPartitions: 3,
        replicationFactor: 1,
      })),
    });
  } finally {
    await admin.disconnect();
  }
}

module.exports = { createClient, ensureTopics };
