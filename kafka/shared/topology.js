// Single source of truth for topic/group names, same role this file played
// in the RabbitMQ version for exchange/queue names.

module.exports = {
  CLIENT_ID: "order-pipeline",
  BROKERS: (process.env.KAFKA_BROKERS || "localhost:9092").split(","),
  MAX_RETRIES: 3,

  TOPICS: {
    orders: "orders",
    // Kafka has no native per-message redelivery or DLX like RabbitMQ, so
    // "retry" and "dead letter" are just... more topics, with a consumer
    // that treats them specially. This is the standard pattern.
    notificationsRetry: "orders-notifications-retry",
    dlq: "orders-dlq",
  },

  // Each service gets its OWN consumer group. That's what makes all three
  // receive every message independently — the Kafka equivalent of the
  // RabbitMQ version's topic exchange bound to three separate queues.
  GROUPS: {
    notifications: "notifications-group",
    inventory: "inventory-group",
    analytics: "analytics-group",
  },
};
