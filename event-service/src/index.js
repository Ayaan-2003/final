const express = require('express');
const { Pool } = require('pg');
const jwt = require('jsonwebtoken');
const amqp = require('amqplib');

const app = express();
app.use(express.json());

const pool = new Pool({
  host: process.env.DB_HOST,
  port: process.env.DB_PORT,
  user: process.env.DB_USER,
  password: process.env.DB_PASSWORD,
  database: process.env.DB_NAME,
});

const JWT_SECRET = process.env.JWT_SECRET || 'fallback_secret';
const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://localhost';
const QUEUE_NAME = 'event_notifications';
let channel = null;

// Connect to RabbitMQ with retries
async function connectRabbitMQ() {
  let retries = 15;
  while (retries > 0) {
    try {
      const connection = await amqp.connect(RABBITMQ_URL);
      channel = await connection.createChannel();
      await channel.assertQueue(QUEUE_NAME, { durable: true });
      console.log('✅ Connected to RabbitMQ');
      return;
    } catch (err) {
      console.log(`RabbitMQ not ready, retrying... (${retries} left)`);
      retries--;
      await new Promise(r => setTimeout(r, 4000));
    }
  }
  console.error('❌ Could not connect to RabbitMQ');
}

// Initialize DB
async function initDB() {
  let retries = 10;
  while (retries > 0) {
    try {
      await pool.query(`
        CREATE TABLE IF NOT EXISTS events (
          id SERIAL PRIMARY KEY,
          title VARCHAR(200) NOT NULL,
          description TEXT,
          location VARCHAR(200),
          event_date TIMESTAMP,
          created_by INTEGER NOT NULL,
          created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
      `);
      console.log('✅ Event DB initialized');
      break;
    } catch (err) {
      console.log(`DB not ready, retrying... (${retries} left)`);
      retries--;
      await new Promise(r => setTimeout(r, 3000));
    }
  }
}

// JWT Middleware
function authenticate(req, res, next) {
  const authHeader = req.headers['authorization'];
  if (!authHeader) return res.status(401).json({ error: 'No token provided' });
  const token = authHeader.split(' ')[1];
  try {
    const decoded = jwt.verify(token, JWT_SECRET);
    req.user = decoded;
    next();
  } catch (err) {
    return res.status(401).json({ error: 'Invalid or expired token' });
  }
}

// POST /events — Create Event
app.post('/events', authenticate, async (req, res) => {
  const { title, description, location, event_date } = req.body;
  if (!title) return res.status(400).json({ error: 'title is required' });
  try {
    const result = await pool.query(
      'INSERT INTO events (title, description, location, event_date, created_by) VALUES ($1, $2, $3, $4, $5) RETURNING *',
      [title, description, location, event_date, req.user.userId]
    );
    const event = result.rows[0];
    // Publish to RabbitMQ
    if (channel) {
      const message = JSON.stringify({
        eventId: event.id,
        title: event.title,
        location: event.location,
        event_date: event.event_date,
        created_by: req.user.username,
        timestamp: new Date().toISOString(),
      });
      channel.sendToQueue(QUEUE_NAME, Buffer.from(message), { persistent: true });
      console.log(`📤 Event published to RabbitMQ: ${event.title}`);
    }
    res.status(201).json({ message: 'Event created successfully', event });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Failed to create event' });
  }
});

// GET /events — View All Events
app.get('/events', authenticate, async (req, res) => {
  try {
    const result = await pool.query('SELECT * FROM events ORDER BY created_at DESC');
    res.json({ events: result.rows, count: result.rowCount });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Failed to fetch events' });
  }
});

// GET /events/:id — View Single Event
app.get('/events/:id', authenticate, async (req, res) => {
  try {
    const result = await pool.query('SELECT * FROM events WHERE id = $1', [req.params.id]);
    if (result.rows.length === 0) return res.status(404).json({ error: 'Event not found' });
    res.json({ event: result.rows[0] });
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: 'Failed to fetch event' });
  }
});

// GET /health
app.get('/health', (req, res) => res.json({ status: 'Event Service OK' }));

const PORT = process.env.PORT || 3002;
app.listen(PORT, async () => {
  await initDB();
  await connectRabbitMQ();
  console.log(`🚀 Event Service running on port ${PORT}`);
});
