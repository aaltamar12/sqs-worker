'use strict';

const https = require('https');

const MAX_RETRIES = 3;
const RETRY_DELAYS_MS = [1000, 5000, 15000];

/**
 * Webhook event processor — forwards SQS messages to configured endpoint URLs.
 * Implements exponential retry with dead-letter awareness.
 */
async function processWebhook(message) {
  const { endpoint, payload, headers = {}, eventType } = message;

  if (!endpoint || !payload) {
    throw new Error(`Invalid webhook message: missing endpoint or payload. eventType=${eventType}`);
  }

  const body = typeof payload === 'string' ? payload : JSON.stringify(payload);
  let lastError;

  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    try {
      const response = await post(endpoint, body, {
        'Content-Type': 'application/json',
        'X-Webhook-Event': eventType || 'generic',
        'X-Delivery-Attempt': String(attempt + 1),
        ...headers,
      });

      if (response.statusCode >= 200 && response.statusCode < 300) {
        console.log(`Webhook delivered: ${eventType} -> ${endpoint} [${response.statusCode}] attempt=${attempt + 1}`);
        return { delivered: true, statusCode: response.statusCode, attempts: attempt + 1 };
      }

      lastError = new Error(`HTTP ${response.statusCode} from ${endpoint}`);
      console.warn(`Webhook delivery failed: attempt=${attempt + 1} status=${response.statusCode}`);
    } catch (err) {
      lastError = err;
      console.warn(`Webhook delivery error: attempt=${attempt + 1} error=${err.message}`);
    }

    if (attempt < MAX_RETRIES) {
      await sleep(RETRY_DELAYS_MS[attempt]);
    }
  }

  throw lastError;
}

function post(url, body, headers) {
  return new Promise((resolve, reject) => {
    const parsed = new URL(url);
    const options = {
      hostname: parsed.hostname,
      port: parsed.port || 443,
      path: parsed.pathname + parsed.search,
      method: 'POST',
      headers: { ...headers, 'Content-Length': Buffer.byteLength(body) },
    };
    const req = https.request(options, (res) => {
      res.resume();
      resolve({ statusCode: res.statusCode });
    });
    req.on('error', reject);
    req.setTimeout(10000, () => { req.destroy(); reject(new Error('Request timeout')); });
    req.write(body);
    req.end();
  });
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

module.exports = { processWebhook };
