import express from "express";
import bodyParser from "body-parser";
import pool from "./db/postgres.js";       // Postgres connection
import Item from "./models/Item.js";       // MongoDB model
import redis from "./db/redis.js";         // Redis connection
import db from "./db/mongo.js";            // MongoDB connection
import amqplib from "amqplib";             // RabbitMQ

const app = express();
app.use(bodyParser.json());

// -------------------- RABBITMQ --------------------
const RABBIT_URL = process.env.RABBIT_URL || "amqp://guest:guest@localhost:5672";
let channel;

const connectRabbitMQ = async () => {
  try {
    const connection = await amqplib.connect(RABBIT_URL);
    channel = await connection.createChannel();
    console.log("✅ Connected to RabbitMQ");
  } catch (err) {
    console.error("RabbitMQ connection error:", err);
  }
};

// Publish message to a queue
const publishMessage = async (queue, msg) => {
  if (!channel) return console.error("RabbitMQ channel not initialized");
  await channel.assertQueue(queue, { durable: true });
  channel.sendToQueue(queue, Buffer.from(JSON.stringify(msg)), { persistent: true });
};

// Optional: consume messages for logging
const consumeMessage = async (queue, callback) => {
  if (!channel) return console.error("RabbitMQ channel not initialized");
  await channel.assertQueue(queue, { durable: true });
  channel.consume(queue, (msg) => {
    if (msg !== null) {
      callback(JSON.parse(msg.content.toString()));
      channel.ack(msg);
    }
  });
};

connectRabbitMQ();
consumeMessage("new_postgres_items", (msg) => console.log("📥 New Postgres item message:", msg));
consumeMessage("new_mongo_items", (msg) => console.log("📥 New Mongo item message:", msg));

// -------------------- HEALTH CHECK --------------------
app.get("/health", (req, res) => {
  res.json({ status: "ok", message: "API is running 🚀" });
});

// -------------------- POSTGRES ENDPOINTS --------------------

// GET all Postgres items with Redis caching
app.get("/items", async (req, res) => {
  try {
    const cacheKey = "postgres_items";
    const cached = await redis.get(cacheKey);
    if (cached) return res.json(JSON.parse(cached));

    const result = await pool.query("SELECT * FROM items");
    const items = result.rows;

    await redis.set(cacheKey, JSON.stringify(items), "EX", 60);

    res.json(items);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Database error" });
  }
});

// POST a new Postgres item, invalidate cache, publish message
app.post("/items", async (req, res) => {
  const { name, description } = req.body;
  try {
    const result = await pool.query(
      "INSERT INTO items (name, description) VALUES ($1, $2) RETURNING *",
      [name, description]
    );

    await redis.del("postgres_items"); // Invalidate cache
    await publishMessage("new_postgres_items", result.rows[0]); // Publish message

    res.status(201).json(result.rows[0]);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "Database error" });
  }
});

// -------------------- MONGODB ENDPOINTS --------------------

// GET all Mongo items with Redis caching
app.get("/mongo/items", async (req, res) => {
  try {
    const cacheKey = "mongo_items";
    const cached = await redis.get(cacheKey);
    if (cached) return res.json(JSON.parse(cached));

    const items = await Item.find();
    await redis.set(cacheKey, JSON.stringify(items), "EX", 60);

    res.json(items);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "MongoDB error" });
  }
});

// POST a new Mongo item, invalidate cache, publish message
app.post("/mongo/items", async (req, res) => {
  try {
    const item = new Item(req.body);
    await item.save();

    await redis.del("mongo_items"); // Invalidate cache
    await publishMessage("new_mongo_items", item); // Publish message

    res.status(201).json(item);
  } catch (err) {
    console.error(err);
    res.status(500).json({ error: "MongoDB error" });
  }
});

// -------------------- SERVER --------------------
const PORT = process.env.PORT || 4000;
app.listen(PORT, "0.0.0.0", () => console.log(`API running on port ${PORT}`));
