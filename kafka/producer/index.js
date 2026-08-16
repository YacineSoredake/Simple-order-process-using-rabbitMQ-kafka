require("dotenv").config();
const express = require("express");
const { v4: uuidv4 } = require("uuid");
const { createClient, ensureTopics } = require("../shared/kafka");
const { TOPICS } = require("../shared/topology");

const PORT = process.env.PORT || 3000;

async function main() {
  const kafka = createClient();
  await ensureTopics(kafka, [TOPICS.orders]);

  const producer = kafka.producer();
  await producer.connect();

  const app = express();
  app.use(express.json());

  app.post("/orders", async (req, res) => {
    const { customer, items } = req.body;
    if (!customer || !Array.isArray(items) || items.length === 0) {
      return res.status(400).json({
        error: "customer (string) and items (non-empty array of {sku, qty}) are required",
      });
    }

    const order = {
      orderId: uuidv4(),
      customer,
      items,
      createdAt: new Date().toISOString(),
    };

    // Keying by customer means every order from the same customer lands on
    // the same partition, so they're processed in order relative to each
    // other. Orders from different customers can land on different
    // partitions and get picked up by different consumer instances in
    // parallel — that's Kafka's scaling model, and the reason the key
    // matters even though nothing here is ordering-sensitive yet.
    await producer.send({
      topic: TOPICS.orders,
      messages: [
        {
          key: order.customer,
          value: JSON.stringify(order),
          headers: { "x-retry-count": "0" },
        },
      ],
    });

    console.log(`→ published order.created for ${order.orderId} (key=${order.customer})`);
    res.status(202).json({ message: "Order accepted", orderId: order.orderId });
  });

  app.listen(PORT, () => {
    console.log(`Producer API listening on http://localhost:${PORT}`);
    console.log(
      `Try: curl -X POST http://localhost:${PORT}/orders -H "Content-Type: application/json" -d '{"customer":"Alice","items":[{"sku":"widget-1","qty":2}]}'`
    );
  });

  const shutdown = async () => {
    await producer.disconnect();
    process.exit(0);
  };
  process.on("SIGINT", shutdown);
  process.on("SIGTERM", shutdown);
}

main().catch((err) => {
  console.error("Producer failed to start:", err);
  process.exit(1);
});
