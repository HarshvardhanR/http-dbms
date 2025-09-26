import amqplib from "amqplib";

const RABBIT_URL = process.env.RABBIT_URL || "amqp://guest:guest@rabbitmq:5672";

let channel;

export const connectRabbitMQ = async () => {
  try {
    const connection = await amqplib.connect(RABBIT_URL);
    channel = await connection.createChannel();
    console.log("✅ Connected to RabbitMQ");
  } catch (err) {
    console.error("RabbitMQ connection error:", err);
  }
};

export const publishMessage = async (queue, msg) => {
  if (!channel) return console.error("RabbitMQ channel not initialized");
  await channel.assertQueue(queue, { durable: true });
  channel.sendToQueue(queue, Buffer.from(JSON.stringify(msg)), { persistent: true });
};

export const consumeMessage = async (queue, callback) => {
  if (!channel) return console.error("RabbitMQ channel not initialized");
  await channel.assertQueue(queue, { durable: true });
  channel.consume(queue, (msg) => {
    if (msg !== null) {
      callback(JSON.parse(msg.content.toString()));
      channel.ack(msg);
    }
  });
};
