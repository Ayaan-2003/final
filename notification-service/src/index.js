const express = require('express');
const amqp = require('amqplib');
const fs = require('fs');
const path = require('path');

const app = express();
app.use(express.json());

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE_NAME = 'event_notifications';
const LOG_DIR = process.env.LOG_DIR || './logs';

// Ensure log directory exists
if (!fs.existsSync(LOG_DIR)) fs.mkdirSync(LOG_DIR, { recursive: true });

// Save log to JSON file (simulated lakehouse ingestion)
function saveEventLog(eventData) {
  const date = new Date();
  const dateStr = date.toISOString().split('T')[0]; // YYYY-MM-DD
  const logFile = path.join(LOG_DIR, `events_${dateStr}.json`);

  let logs = [];
  if (fs.existsSync(logFile)) {
    try {
      const raw = fs.readFileSync(logFile, 'utf8');
      logs = JSON.parse(raw);
    } catch (e) {
      logs = [];
    }
  }

  const logEntry = {
    ingestion_id: `LOG_${Date.now()}`,
    ingestion_time: new Date().toISOString(),
    source: 'event_service',
    partition_date: dateStr,
    data: eventData,
  };

  logs.push(logEntry);
  fs.writeFileSync(logFile, JSON.stringify(logs, null, 2));
  console.log(`📁 Log saved to ${logFile}`);
  return logEntry;
}

// Connect to RabbitMQ and consume messages
async function startConsumer() {
  let retries = 15;
  while (retries > 0) {
    try {
      const connection = await amqp.connect(RABBITMQ_URL);
      const channel = await connection.createChannel();
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      channel.prefetch(1);
      console.log(`✅ Notification Service listening on queue: ${QUEUE_NAME}`);
      channel.consume(QUEUE_NAME, (msg) => {
        if (msg !== null) {
          const eventData = JSON.parse(msg.content.toString());
          console.log(`🔔 Notification received for event: ${eventData.title}`);
          // Simulate notification
          console.log(`📧 [NOTIFICATION] New event created by ${eventData.created_by}: "${eventData.title}" at ${eventData.location}`);
          // Save to lakehouse log
          const logEntry = saveEventLog(eventData);
          console.log(`🏠 [LAKEHOUSE] Log entry ingested: ${logEntry.ingestion_id}`);
          channel.ack(msg);
        }
      });
      return;
    } catch (err) {
      console.log(`RabbitMQ not ready, retrying... (${retries} left)`);
      retries--;
      await new Promise(r => setTimeout(r, 4000));
    }
  }
}

// GET /logs — View all log files (analytical endpoint)
app.get('/logs', (req, res) => {
  try {
    const files = fs.readdirSync(LOG_DIR).filter(f => f.endsWith('.json'));
    const allLogs = [];
    files.forEach(file => {
      const raw = fs.readFileSync(path.join(LOG_DIR, file), 'utf8');
      const logs = JSON.parse(raw);
      allLogs.push(...logs);
    });
    res.json({ total_logs: allLogs.length, logs: allLogs });
  } catch (err) {
    res.status(500).json({ error: 'Failed to read logs' });
  }
});

// GET /health
app.get('/health', (req, res) => res.json({ status: 'Notification Service OK' }));

const PORT = process.env.PORT || 3003;
app.listen(PORT, async () => {
  await startConsumer();
  console.log(`🚀 Notification Service running on port ${PORT}`);
});
