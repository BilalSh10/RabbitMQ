import amqp from "amqplib";

const RABBITMQ_URL = process.env.RABBITMQ_URL || "amqp://localhost";
const QUEUE_NAME = "tasks_queue";
const DLQ_NAME = "tasks_queue_dlq";
const QUEUE_NAME_RETRY = "tasks_queue_retry";
const RESPONSE_QUEUE_NAME = "response_queue"; // Queue for receiving messages from expressReceiver
const RESPONSE_DLQ_NAME = "response_queue_dlq";
const RESPONSE_QUEUE_NAME_RETRY = "response_queue_retry";
const MAX_RETRIES = 3;

export async function sendToRabbitMQ(data: any) {
  const connection = await amqp.connect(RABBITMQ_URL);
  const channel = await connection.createChannel();

  // Set prefetch to 1 for fair dispatch
  await channel.prefetch(1);

  // Assert main queue with DLQ configuration
  await channel.assertQueue(QUEUE_NAME, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": DLQ_NAME,
    },
  });

  // Assert DLQ
  await channel.assertQueue(DLQ_NAME, { durable: true });

  // Assert retry queue
  await channel.assertQueue(QUEUE_NAME_RETRY, {
    durable: true,
    arguments: {
      "x-dead-letter-exchange": "",
      "x-dead-letter-routing-key": QUEUE_NAME,
      "x-message-ttl": 5000, // 5 seconds before retry
    },
  });

  // Add retry count to message
  const messageData = {
    ...data,
    retryCount: data.retryCount || 0,
    maxRetries: MAX_RETRIES,
  };

  channel.sendToQueue(QUEUE_NAME, Buffer.from(JSON.stringify(messageData)), {
    persistent: true,
  });

  console.log("🐰 Sent to RabbitMQ (tasks_queue):", messageData);

  await channel.close();
  await connection.close();
}

export async function consumeFromRabbitMQ(callback: (message: any) => void) {
  try {
    const connection = await amqp.connect(RABBITMQ_URL);
    const channel = await connection.createChannel();

    // Set prefetch to 1 for fair dispatch
    await channel.prefetch(1);

    // Assert response queue with DLQ configuration
    await channel.assertQueue(RESPONSE_QUEUE_NAME, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": RESPONSE_DLQ_NAME,
      },
    });

    // Assert DLQ
    await channel.assertQueue(RESPONSE_DLQ_NAME, { durable: true });

    // Assert retry queue
    await channel.assertQueue(RESPONSE_QUEUE_NAME_RETRY, {
      durable: true,
      arguments: {
        "x-dead-letter-exchange": "",
        "x-dead-letter-routing-key": RESPONSE_QUEUE_NAME,
        "x-message-ttl": 5000, // 5 seconds before retry
      },
    });

    console.log(`🐰 Express listening on queue: ${RESPONSE_QUEUE_NAME}`);

    channel.consume(RESPONSE_QUEUE_NAME, (msg) => {
      if (msg) {
        const content = msg.content.toString();
        console.log("📨 Received message:", content);

        try {
          const data = JSON.parse(content);
          const retryCount = data.retryCount || 0;

          try {
            callback(data);
            channel.ack(msg);
            console.log("✅ Message processed successfully");
          } catch (processingError) {
            console.error("Error processing message:", processingError);

            // Check if we should retry
            if (retryCount < MAX_RETRIES) {
              const retryData = {
                ...data,
                retryCount: retryCount + 1,
              };
              console.log(
                `♻️ Retrying message (attempt ${retryCount + 1}/${MAX_RETRIES})`
              );
              channel.sendToQueue(
                RESPONSE_QUEUE_NAME_RETRY,
                Buffer.from(JSON.stringify(retryData)),
                { persistent: true }
              );
              channel.ack(msg);
            } else {
              // Max retries exceeded, send to DLQ
              console.error("❌ Max retries exceeded, sending to DLQ:", data);
              channel.sendToQueue(
                RESPONSE_DLQ_NAME,
                Buffer.from(JSON.stringify(data)),
                {
                  persistent: true,
                }
              );
              channel.ack(msg);
            }
          }
        } catch (error) {
          console.error("Error parsing message:", error);
          channel.nack(msg, false, false); // Don't requeue on parse error
        }
      }
    });

    // Handle connection close
    connection.on("error", (err) => {
      console.error("RabbitMQ connection error:", err);
      setTimeout(() => consumeFromRabbitMQ(callback), 5000);
    });

    connection.on("close", () => {
      console.log("RabbitMQ connection closed");
      setTimeout(() => consumeFromRabbitMQ(callback), 5000);
    });
  } catch (error) {
    console.error("Failed to connect to RabbitMQ:", error);
    setTimeout(() => consumeFromRabbitMQ(callback), 5000);
  }
}
