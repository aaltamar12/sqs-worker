const { SqsConsumer } = require("./consumers/sqsConsumer");

const HANDLERS = {
  "order.confirmed": async (data) => console.log("Order confirmed:", data.orderId),
  "user.registered": async (data) => console.log("User registered:", data.userId)
};

const consumer = new SqsConsumer({
  queueUrl: process.env.QUEUE_URL,
  handler: async (payload) => {
    const fn = HANDLERS[payload.eventType];
    if (!fn) { console.warn("Unknown event:", payload.eventType); return; }
    await fn(payload.data);
  },
  concurrency: 5,
  batchSize: 10
});

consumer.start().catch(err => { console.error("Fatal:", err); process.exit(1); });
