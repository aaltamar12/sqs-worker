const { SQSClient, ReceiveMessageCommand, DeleteMessageCommand } = require("@aws-sdk/client-sqs");

const sqs = new SQSClient({ region: process.env.AWS_REGION || "us-east-1" });

class SqsConsumer {
  constructor({ queueUrl, handler, concurrency = 5, batchSize = 10 }) {
    this.queueUrl = queueUrl;
    this.handler = handler;
    this.concurrency = concurrency;
    this.batchSize = batchSize;
    this.running = false;
    this.active = 0;
  }

  async start() {
    this.running = true;
    console.log(`Consumer started: ${this.queueUrl}`);
    process.on("SIGTERM", () => this.stop());
    process.on("SIGINT",  () => this.stop());
    while (this.running) await this.poll();
  }

  stop() { this.running = false; console.log("Consumer stopping..."); }

  async poll() {
    try {
      const { Messages = [] } = await sqs.send(new ReceiveMessageCommand({
        QueueUrl: this.queueUrl,
        MaxNumberOfMessages: Math.min(this.batchSize, this.concurrency - this.active),
        WaitTimeSeconds: 20,
        AttributeNames: ["ApproximateReceiveCount"]
      }));

      await Promise.all(Messages.map(msg => this.process(msg)));
    } catch (err) {
      console.error("Poll error:", err.message);
      await new Promise(r => setTimeout(r, 5000));
    }
  }

  async process(message) {
    this.active++;
    try {
      await this.handler(JSON.parse(message.Body), message);
      await sqs.send(new DeleteMessageCommand({ QueueUrl: this.queueUrl, ReceiptHandle: message.ReceiptHandle }));
    } catch (err) {
      console.error("Message failed:", message.MessageId, err.message);
    } finally {
      this.active--;
    }
  }
}

module.exports = { SqsConsumer };
