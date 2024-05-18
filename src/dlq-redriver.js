'use strict';

const { SQSClient, ReceiveMessageCommand, SendMessageCommand, DeleteMessageCommand } = require('@aws-sdk/client-sqs');

const sqs = new SQSClient({ region: process.env.AWS_REGION });
const DLQ_URL = process.env.SQS_DLQ_URL;
const QUEUE_URL = process.env.SQS_QUEUE_URL;

/**
 * Dead-letter queue redriver — moves messages from DLQ back to the main queue.
 * Run manually or via cron after fixing the underlying processing error.
 * Logs each message before redriving so failures can be investigated.
 */
async function redriveAll({ dryRun = false, maxMessages = 1000 } = {}) {
  let redriven = 0;
  let errors = 0;

  console.log(`DLQ redriver starting — dryRun=${dryRun} maxMessages=${maxMessages}`);

  while (redriven + errors < maxMessages) {
    const { Messages } = await sqs.send(new ReceiveMessageCommand({
      QueueUrl: DLQ_URL,
      MaxNumberOfMessages: 10,
      WaitTimeSeconds: 0,
    }));

    if (!Messages || Messages.length === 0) break;

    for (const msg of Messages) {
      console.log(`Redriving message: id=${msg.MessageId} body=${msg.Body.slice(0, 120)}`);

      if (!dryRun) {
        try {
          await sqs.send(new SendMessageCommand({
            QueueUrl: QUEUE_URL,
            MessageBody: msg.Body,
            MessageAttributes: msg.MessageAttributes,
          }));
          await sqs.send(new DeleteMessageCommand({
            QueueUrl: DLQ_URL,
            ReceiptHandle: msg.ReceiptHandle,
          }));
          redriven++;
        } catch (err) {
          console.error(`Failed to redrive message ${msg.MessageId}: ${err.message}`);
          errors++;
        }
      } else {
        redriven++;
      }
    }
  }

  console.log(`DLQ redriver done — redriven=${redriven} errors=${errors}`);
  return { redriven, errors };
}

module.exports = { redriveAll };

if (require.main === module) {
  const dryRun = process.argv.includes('--dry-run');
  redriveAll({ dryRun }).catch((err) => { console.error(err); process.exit(1); });
}
