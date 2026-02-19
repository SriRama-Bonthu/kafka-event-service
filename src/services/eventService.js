const { v4: uuidv4 } = require("uuid");

const allowedEventTypes = new Set(["LOGIN", "LOGOUT", "PRODUCT_VIEW"]);

function validateEventInput(input) {
  const errors = [];

  if (!input || typeof input !== "object") {
    errors.push("Body must be a JSON object.");
  } else {
    if (!input.userId || typeof input.userId !== "string") {
      errors.push("userId is required and must be a string.");
    }

    if (!input.eventType || typeof input.eventType !== "string") {
      errors.push("eventType is required and must be a string.");
    } else if (!allowedEventTypes.has(input.eventType)) {
      errors.push("eventType must be one of LOGIN, LOGOUT, PRODUCT_VIEW.");
    }

    if (input.payload && typeof input.payload !== "object") {
      errors.push("payload must be an object when provided.");
    }
  }

  return {
    ok: errors.length === 0,
    errors
  };
}

function createUserEvent(input) {
  return {
    eventId: uuidv4(),
    userId: input.userId,
    eventType: input.eventType,
    timestamp: new Date().toISOString(),
    payload: input.payload || {}
  };
}

async function publishUserEvent(producer, topic, event) {
  await producer.send({
    topic,
    messages: [{ key: event.eventId, value: JSON.stringify(event) }]
  });
}

function isValidUserEvent(event) {
  return (
    event &&
    typeof event.eventId === "string" &&
    typeof event.userId === "string" &&
    typeof event.eventType === "string" &&
    typeof event.timestamp === "string"
  );
}

function processUserEvent(store, event) {
  if (!isValidUserEvent(event)) {
    return { accepted: false, reason: "invalid" };
  }

  const stored = store.addEvent(event);
  return { accepted: stored, reason: stored ? "stored" : "duplicate" };
}

module.exports = {
  validateEventInput,
  createUserEvent,
  publishUserEvent,
  isValidUserEvent,
  processUserEvent
};
