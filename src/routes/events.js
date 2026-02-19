const express = require("express");
const {
  validateEventInput,
  createUserEvent,
  publishUserEvent
} = require("../services/eventService");

function createEventsRouter({ eventStore, producer, topic, logger }) {
  const router = express.Router();

  router.post("/generate", async (req, res) => {
    const validation = validateEventInput(req.body);

    if (!validation.ok) {
      return res.status(400).json({ errors: validation.errors });
    }

    const event = createUserEvent(req.body);

    try {
      await publishUserEvent(producer, topic, event);
      return res.status(201).json({ eventId: event.eventId });
    } catch (error) {
      logger.error({ err: error }, "Failed to publish event");
      return res.status(500).json({ error: "Failed to publish event" });
    }
  });

  router.get("/processed", (req, res) => {
    return res.json(eventStore.getAll());
  });

  return router;
}

module.exports = { createEventsRouter };
