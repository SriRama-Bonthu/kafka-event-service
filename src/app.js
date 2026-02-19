const express = require("express");
const pinoHttp = require("pino-http");

function createApp({ eventStore, producer, topic, logger }) {
  const app = express();

  app.use(express.json());
  app.use(pinoHttp({ logger }));

  app.get("/health", (req, res) => {
    res.status(200).json({ status: "ok" });
  });

  const { createEventsRouter } = require("./routes/events");
  app.use("/events", createEventsRouter({ eventStore, producer, topic, logger }));

  return app;
}

module.exports = { createApp };
