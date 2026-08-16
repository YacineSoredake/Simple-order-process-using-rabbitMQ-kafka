const { MAX_RETRIES } = require("./topology");

/**
 * Wraps channel.consume with:
 *  - manual ack (so a crashed consumer redelivers the message, not silently drops it)
 *  - retry with linear backoff, tracked via an x-retry-count header
 *  - dead-lettering (nack, no requeue) once MAX_RETRIES is exhausted,
 *    which RabbitMQ routes to the DLX because of how the queue was declared
 *
 * @param {import('amqplib').Channel} channel
 * @param {string} queueName
 * @param {(payload: any) => Promise<void>} handler - your business logic; throw to trigger a retry
 */
function consumeWithRetry(channel, queueName, handler) {
  // Only ever hand this consumer one unacked message at a time. This is what
  // makes "kill the process mid-message" a meaningful thing to try later —
  // without prefetch(1), a fast consumer could ack a dozen messages before
  // you get the chance to kill -9 it.
  channel.prefetch(1);

  channel.consume(
    queueName,
    async (msg) => {
      if (!msg) return;

      const headers = msg.properties.headers || {};
      const retryCount = headers["x-retry-count"] || 0;

      let payload;
      try {
        payload = JSON.parse(msg.content.toString());
      } catch (err) {
        console.error(`[${queueName}] unparseable message, dead-lettering`, err.message);
        channel.nack(msg, false, false);
        return;
      }

      try {
        await handler(payload);
        channel.ack(msg);
      } catch (err) {
        if (retryCount < MAX_RETRIES) {
          const nextRetry = retryCount + 1;
          console.warn(
            `[${queueName}] failed for order ${payload.orderId} (${err.message}) — retry ${nextRetry}/${MAX_RETRIES}`
          );
          // Re-publish a copy with the counter bumped, then ack the original.
          // A short backoff avoids hammering a dependency that's down.
          setTimeout(() => {
            channel.sendToQueue(queueName, msg.content, {
              persistent: true,
              headers: { ...headers, "x-retry-count": nextRetry },
            });
          }, 1000 * nextRetry);
          channel.ack(msg);
        } else {
          console.error(
            `[${queueName}] gave up on order ${payload.orderId} after ${MAX_RETRIES} retries — dead-lettering`
          );
          channel.nack(msg, false, false); // queue's x-dead-letter-exchange sends this to the DLX
        }
      }
    },
    { noAck: false }
  );
}

module.exports = { consumeWithRetry };
