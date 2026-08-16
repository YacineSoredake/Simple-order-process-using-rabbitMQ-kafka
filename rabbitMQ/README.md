# Order Processing Pipeline

Practice project for RabbitMQ: one producer, three independent consumers,
manual ack, retry with backoff, a dead-letter queue, and an idempotency guard.

```
producer (POST /orders)
      |
      v  publishes "order.created"
 orders_exchange (topic)
   /        |        \
  v         v         v
notifications  inventory  analytics     <- three separate queues, same event
   |             |
   (retries)   (idempotency check)
   |
   v (after 3 failed retries)
 orders_dlx -> orders_dead_letter_queue
```

## 1. Start RabbitMQ

```bash
docker compose up -d
```

Management UI: http://localhost:15672 (user: `guest`, pass: `guest`). Keep this
tab open while you test — watching message counts move between queues in real
time is most of the point of this project.

## 2. Install deps and configure

```bash
npm install
cp .env.example .env
```

## 3. Run everything (4 separate terminals)

```bash
npm run producer       # terminal 1
npm run notifications  # terminal 2
npm run inventory      # terminal 3
npm run analytics      # terminal 4
```

## 4. Send an order

```bash
curl -X POST http://localhost:3000/orders \
  -H "Content-Type: application/json" \
  -d '{"customer":"Alice","items":[{"sku":"widget-1","qty":2}]}'
```

Watch all three consumer terminals react to the same event independently.

## Things to actually try (this is where the learning happens)

**1. Retry with backoff**
`notifications.js` fails ~30% of the time on purpose. Send a handful of
orders and watch the terminal — you'll see `retry 1/3`, `retry 2/3` etc. with
increasing delay before it either succeeds or gets dead-lettered.

**2. Dead-lettering**
Stop `notifications.js` and restart it with `SIMULATED_FAIL_RATE=1 npm run
notifications` (always fails), then send one order. After 3 retries it stops
retrying — check the management UI, `orders_dead_letter_queue` will have 1
message in it. Inspect the message there; the payload is unchanged, just
rerouted. Restart normally (no env var) afterward to go back to ~30%.

**3. Crash mid-message → redelivery**
Send an order, and *while* `inventory.js` is processing it (add a
`await delay(3000)` at the top of `decrementStock` if it's too fast to catch),
kill the consumer with `Ctrl+C` or `kill -9 <pid>` before it acks. Restart it —
RabbitMQ redelivers the unacked message, because it never got an ack.

**4. Idempotency**
After trying #3, look at `data/inventory.json` — stock was only decremented
once, even though the message was delivered twice, because of the
`processedOrderIds` check. Remove that check and repeat the crash test to see
stock get double-decremented — that's the failure mode the guard exists for.

## Project layout

```
producer/index.js         Express API, publishes order.created
consumers/notifications.js  simulates a flaky provider -> exercises retry logic
consumers/inventory.js      idempotency guard against duplicate delivery
consumers/analytics.js      simplest consumer, just logs -> shows fanout
shared/topology.js          exchange/queue/routing-key names, single source of truth
shared/rabbitmq.js          connection + queue/exchange setup (idempotent)
shared/consumerHelpers.js   manual ack + retry + dead-letter wrapper
shared/store.js             tiny JSON-file persistence (no DB needed for this)
```

## Natural next steps once this feels easy

- Swap `channel.publish` for a **confirm channel** in the producer so you know
  RabbitMQ actually persisted the message before responding to the client.
- Add a second routing key (e.g. `order.cancelled`) and a consumer that only
  cares about cancellations — practice topic-exchange wildcard bindings.
- Redo the same scenario on **Kafka** (consumer groups, partitions, offsets)
  and notice how differently "retry" and "redelivery" work there.
