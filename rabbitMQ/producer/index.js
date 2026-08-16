require("dotenv").config();
const express = require("express");
const { v4: uuidv4 } = require("uuid");
const { connect, assertTopology } = require("../shared/rabbitmq");
const { EXCHANGE, ROUTING_KEY_ORDER_CREATED } = require("../shared/topology");

const PORT = process.env.PORT || 3000;
const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost:5672";

async function main() {
  const { channel } = await connect(RABBITMQ_URL);
  await assertTopology(channel);

  const app = express();
  app.use(express.json());

  app.post("/orders", (req, res) => {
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

    // channel.publish is fire-and-forget. For real reliability you'd use a
    // confirm channel (channel.waitForConfirms) so you know RabbitMQ actually
    // persisted the message before you respond 202 to the client — worth
    // trying as a follow-up once the basic flow works.
    channel.publish(EXCHANGE, ROUTING_KEY_ORDER_CREATED, Buffer.from(JSON.stringify(order)), {
      persistent: true,
      contentType: "application/json",
    });

    console.log(`→ published order.created for ${order.orderId}`);
    res.status(202).json({ message: "Order accepted", orderId: order.orderId });
  });

  app.listen(PORT, () => {
    console.log(`Producer API listening on http://localhost:${PORT}`);
    console.log(`Try: curl -X POST http://localhost:${PORT}/orders -H "Content-Type: application/json" -d '{"customer":"Alice","items":[{"sku":"widget-1","qty":2}]}'`);
  });
}

main().catch((err) => {
  console.error("Producer failed to start:", err);
  process.exit(1);
});
