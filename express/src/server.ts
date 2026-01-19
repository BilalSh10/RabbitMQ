import express from "express";
import { sendToRabbitMQ, consumeFromRabbitMQ } from "./rabbitmq";

const app = express();
app.use(express.json());

// Store received messages in memory
const receivedMessages: any[] = [];

app.get("/health", (req, res) => {
  res.status(200).json({ status: "healthy" });
});

app.post("/send-task", async (req, res) => {
  try {
    await sendToRabbitMQ({
      message: "Hello from Express 👋",
      body: req.body,
      timestamp: new Date().toISOString(),
    });

    res.status(200).json({
      success: true,
      msg: "Message sent to RabbitMQ",
    });
  } catch (error) {
    console.error(error);
    res.status(500).json({
      success: false,
      error: "Failed to send message",
    });
  }
});

// Get all received messages
app.get("/messages", (_req, res) => {
  res.json({
    count: receivedMessages.length,
    messages: receivedMessages,
  });
});

// Clear messages
app.post("/messages/clear", (_req, res) => {
  receivedMessages.length = 0;
  res.json({ message: "Messages cleared" });
});

// Message handler callback
const handleMessage = (data: any) => {
  console.log("Processing received message:", data);
  receivedMessages.push({
    ...data,
    receivedAt: new Date().toISOString(),
  });
};

// Start RabbitMQ consumer
consumeFromRabbitMQ(handleMessage);

app.listen(3000, () => {
  console.log("🚀 Express running on http://localhost:3000");
});
