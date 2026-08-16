const { MAX_RETRIES } = require("./topology");

function delay(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

/**
 * Runs a consumer with manual offset commits, bounded retry-with-backoff via
 * a dedicated retry topic, and dead-lettering after MAX_RETRIES.
 *
 * KAFKA VS RABBITMQ — READ THIS ONE:
 * kafkajs calls eachMessage sequentially per partition and won't fetch the
 * next message on that partition until this handler resolves. So the
 * `await delay()` below blocks every other message queued up behind this
 * one on the same partition — there's no "leave this one pending and skip
 * ahead" the way RabbitMQ's per-message ack gives you for free. That's why
 * the retry here is short and bounded, and why it's worth actually
 * triggering (see README exercise on consumer lag) instead of taking this
 * comment's word for it.
 */
async function runWithRetry({ consumer, producer, label, retryTopic, dlqTopic, handler }) {
  await consumer.run({
    autoCommit: false,
    eachMessage: async ({ topic: sourceTopic, partition, message }) => {
      const commit = () =>
        consumer.commitOffsets([
          { topic: sourceTopic, partition, offset: (Number(message.offset) + 1).toString() },
        ]);

      const headers = message.headers || {};
      const retryCount = parseInt(headers["x-retry-count"]?.toString() || "0", 10);

      let payload;
      try {
        payload = JSON.parse(message.value.toString());
      } catch (err) {
        console.error(`[${label}] unparseable message, sending straight to DLQ:`, err.message);
        await producer.send({
          topic: dlqTopic,
          messages: [
            { key: message.key, value: message.value, headers: { ...headers, "x-dlq-reason": "unparseable" } },
          ],
        });
        await commit();
        return;
      }

      try {
        await handler(payload);
        await commit();
      } catch (err) {
        if (retryCount < MAX_RETRIES) {
          const nextRetry = retryCount + 1;
          console.warn(
            `[${label}] failed for order ${payload.orderId} (${err.message}) — retry ${nextRetry}/${MAX_RETRIES}`
          );
          await delay(500 * nextRetry); // bounded backoff — see the note above
          await producer.send({
            topic: retryTopic,
            messages: [
              { key: message.key, value: message.value, headers: { ...headers, "x-retry-count": String(nextRetry) } },
            ],
          });
          await commit();
        } else {
          console.error(
            `[${label}] gave up on order ${payload.orderId} after ${MAX_RETRIES} retries — dead-lettering`
          );
          await producer.send({
            topic: dlqTopic,
            messages: [
              { key: message.key, value: message.value, headers: { ...headers, "x-dlq-reason": err.message } },
            ],
          });
          await commit();
        }
      }
    },
  });
}

module.exports = { runWithRetry, delay };
