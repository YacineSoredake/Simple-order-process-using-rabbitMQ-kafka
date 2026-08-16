// Single source of truth for exchange/queue names so the producer and every
// consumer agree on the topology. In a bigger project this is usually where
// you'd also define message schemas.

module.exports = {
  EXCHANGE: "orders_exchange", // topic exchange
  DLX: "orders_dlx", // dead-letter exchange, plain "direct" is enough here
  DLQ: "orders_dead_letter_queue",
  ROUTING_KEY_ORDER_CREATED: "order.created",
  MAX_RETRIES: 3,

  QUEUES: {
    notifications: "notifications_queue",
    inventory: "inventory_queue",
    analytics: "analytics_queue",
  },
};
