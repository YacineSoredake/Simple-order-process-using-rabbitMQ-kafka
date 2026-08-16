# Order Processing Pipeline — Kafka version

Same scenario as the RabbitMQ version: one producer, three independent
consumers reacting to the same event. Rebuilt around Kafka's actual model
instead of just swapping the client library — retries, "ack", and fan-out
all work differently here, and that difference is most of the point.

```
producer (POST /orders)
      |
      v  produces to "orders" topic, key = customer
   orders (3 partitions)
   /        |        \
  v         v         v
notifications-group  inventory-group  analytics-group   <- 3 consumer groups,
   |                    |                                  each gets every message
 (retry topic)      (idempotency check)
   |
   v (after 3 failed retries)
 orders-dlq
```

## If you did the RabbitMQ version first — the concept mapping

| RabbitMQ | Kafka | Note |
|---|---|---|
| exchange + bound queues | topic + consumer groups | each **group.id** gets its own full copy of the topic — that's fan-out here |
| routing key | partition key | `producer.send({ key, ... })` — messages with the same key always land on the same partition |
| per-message `ack`/`nack` | offset **commit** | Kafka tracks *position*, not per-message state — you can't leave one message pending while skipping ahead |
| DLX + dead-letter queue | just... another topic | no native dead-lettering; the retry/DLQ topics in this project are a convention, not a broker feature |
| `prefetch(1)` | (default) | `eachMessage` already processes one message at a time per partition |
| redelivers 1 unacked message | replays from last **committed offset** | a crash can replay several messages, not just one — see exercise 3 |

One more that isn't in the table because it's not really a RabbitMQ
comparison: Kafka topic auto-creation only reliably fires from a **produce**
request, not from a consumer's `subscribe()`. Every service here calls
`ensureTopics()` on startup for exactly that reason — it's the Kafka
equivalent of the RabbitMQ version's `assertQueue`/`assertExchange`, and
without it, whichever consumer happens to start before any order has ever
been published will fail immediately with `UNKNOWN_TOPIC_OR_PARTITION`.

## 1. Start Kafka

```bash
docker compose up -d
```

Kafdrop (topic/partition/message browser, the closest thing to RabbitMQ's
management UI): http://localhost:9000. Keep it open — watching messages land
on specific partitions is most of the point here.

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

Watch all three consumer terminals react independently — same event, three
separate consumer groups, three separate committed positions in the log.

## Things to actually try

**1. Retry via the retry topic**
`notifications.js` fails ~30% of the time on purpose. Send a handful of
orders and watch `retry 1/3`, `retry 2/3` etc. appear, each one really is a
new message on `orders-notifications-retry` — check Kafdrop and you'll see
it sitting there, not some internal broker state.

**2. Dead-lettering**
Stop `notifications.js` and restart it with `SIMULATED_FAIL_RATE=1 npm run
notifications`, then send one order. After 3 retries, open Kafdrop and look
at `orders-dlq` — the message is there, headers intact, tagged with why it
failed. Restart normally afterward.

**3. Crash before committing → replay from last commit, not just one message**
Add `await delay(3000)` at the top of `decrementStock` in
`consumers/inventory.js` so you have time to react. Send 2–3 orders quickly,
then `kill -9` the inventory process mid-processing, before it commits.
Restart it: Kafka replays everything from the last *committed* offset —
if 2 messages were mid-flight, you may see more than one redelivered, not
just the one that was "in progress". Compare this to the RabbitMQ version,
where only the single unacked message came back.

**4. Idempotency**
After test 3, check `data/inventory.json` — stock only moved once per real
order despite the replay, because of the `processedOrderIds` guard. Remove
the guard and repeat to see the double-decrement it's there to prevent.

**5. Kafka-only: partitions and horizontal scaling**
Open a second terminal and run `npm run notifications` again — two processes,
same `group.id`. Kafka rebalances the group and splits the 3 partitions of
`orders` between them. Send several orders and watch the two terminals split
the work. This has no real RabbitMQ equivalent — RabbitMQ scales by adding
more consumers to one queue; Kafka scales by handing out partitions, and a
group can never have more *active* consumers than partitions.

**6. Kafka-only: the head-of-line blocking cost**
Set `SIMULATED_FAIL_RATE=1` and send 5 orders back to back. Every one of
those now retries in place inside `eachMessage`, and kafkajs won't fetch the
next message on that partition until the current one's handler resolves —
so all 5 serialize behind each other's backoff delays. Watch Kafdrop's
consumer-lag column climb on `notifications-group` while this happens. In
the RabbitMQ version, a retrying message never blocked the ones behind it —
this is the concrete cost of Kafka's position-based commits.

## Project layout

```
producer/index.js           Express API, publishes to the orders topic
consumers/notifications.js  flaky simulated provider -> exercises the retry-topic/DLQ pattern
consumers/inventory.js      idempotency guard against replayed messages
consumers/analytics.js      simplest consumer, logs the partition each message landed on
shared/topology.js          topic/group names, single source of truth
shared/kafka.js             Kafka client factory
shared/consumerHelpers.js   manual commit + retry-topic + DLQ wrapper (used by notifications only)
shared/store.js             tiny JSON-file persistence (no DB needed for this)
```

## Natural next steps once this feels easy

- Move the retry delay **out** of `eachMessage` entirely — hold retried
  messages in a small in-memory/db queue with a `retryAfter` timestamp and a
  separate scheduler that re-publishes when due, so the consumer itself never
  blocks. This is what exercise 6 above is pointing at.
- Add a second topic (e.g. `order-cancelled`) and have one consumer subscribe
  to both, to practice handling multiple event types in one group.
- Try `eachBatch` instead of `eachMessage` in the analytics consumer for
  higher-throughput batch processing, and compare the commit logic.
