const amqp = require("amqplib");
const { EXCHANGE, DLX, DLQ } = require("./topology");

async function connect(url) {
  const connection = await amqp.connect(url);
  const channel = await connection.createChannel();
  return { connection, channel };
}

// Declares the topic exchange consumers publish/subscribe through, plus a
// dead-letter exchange + queue that catches anything a consumer gives up on.
// Idempotent — safe to call from every service on startup, in any order.
async function assertTopology(channel) {
  await channel.assertExchange(EXCHANGE, "topic", { durable: true });

  // Fanout is enough for the DLX: we don't care *why* a message died,
  // everything that's dead-lettered just lands in one inspection queue.
  await channel.assertExchange(DLX, "fanout", { durable: true });
  await channel.assertQueue(DLQ, { durable: true });
  await channel.bindQueue(DLQ, DLX, "");
}

// Declares one consumer's queue, bound to the exchange, wired so that a
// message a consumer rejects (nack, requeue=false) is automatically
// forwarded to the DLX instead of being silently dropped.
async function assertConsumerQueue(channel, queueName, routingKey) {
  await channel.assertQueue(queueName, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": DLX,
    },
  });
  await channel.bindQueue(queueName, EXCHANGE, routingKey);
}

module.exports = { connect, assertTopology, assertConsumerQueue };
