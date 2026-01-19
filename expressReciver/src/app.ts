import express from "express";
import { consumeFromRabbitMQ, sendToRabbitMQ } from "./rabbitmq";

const app = express();
const port = 3001;

app.use(express.json());

// Store received events in memory
const receivedEvents: any[] = [];

app.get("/health", (_req, res) => {
  res.status(200).json({ status: "healthy" });
});

// Event handler callback
const handleEvent = (data: any) => {
  console.log("Processing event:", data);
  receivedEvents.push({
    ...data,
    receivedAt: new Date().toISOString(),
  });
};

// Start RabbitMQ consumer
consumeFromRabbitMQ(handleEvent);

app.get("/", (_req, res) => {
  res.send("RabbitMQ Receiver is running!");
});

// Get all received events
app.get("/events", (_req, res) => {
  res.json({
    count: receivedEvents.length,
    events: receivedEvents,
  });
});

// Clear events
app.post("/events/clear", (_req, res) => {
  receivedEvents.length = 0;
  res.json({ message: "Events cleared" });
});

// Send message back to express
app.post("/send-response", async (req, res) => {
  try {
    await sendToRabbitMQ({
      message: "Hello from Express Receiver 👋",
      body: req.body,
      timestamp: new Date().toISOString(),
    });

    res.status(200).json({
      success: true,
      msg: "Response sent to RabbitMQ",
    });
  } catch (error) {
    console.error(error);
    res.status(500).json({
      success: false,
      error: "Failed to send response",
    });
  }
});

app.listen(port, () => {
  console.log(`🚀 Receiver Server is running at http://localhost:${port}`);
});
