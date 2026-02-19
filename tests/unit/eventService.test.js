const {
  validateEventInput,
  createUserEvent,
  publishUserEvent,
  processUserEvent
} = require("../../src/services/eventService");
const { EventStore } = require("../../src/storage/eventStore");

describe("eventService", () => {
  test("validateEventInput rejects invalid payloads", () => {
    const result = validateEventInput({ eventType: "LOGIN" });

    expect(result.ok).toBe(false);
    expect(result.errors).toContain("userId is required and must be a string.");
  });

  test("validateEventInput accepts valid payload", () => {
    const result = validateEventInput({
      userId: "user-1",
      eventType: "LOGOUT",
      payload: { source: "web" }
    });

    expect(result.ok).toBe(true);
    expect(result.errors).toHaveLength(0);
  });

  test("createUserEvent adds id, timestamp, and payload", () => {
    const event = createUserEvent({
      userId: "user-2",
      eventType: "PRODUCT_VIEW"
    });

    expect(event.eventId).toBeDefined();
    expect(event.timestamp).toBeDefined();
    expect(event.payload).toEqual({});
  });

  test("publishUserEvent sends to Kafka", async () => {
    const producer = { send: jest.fn().mockResolvedValue([]) };
    const event = createUserEvent({ userId: "user-3", eventType: "LOGIN" });

    await publishUserEvent(producer, "user-activity-events", event);

    expect(producer.send).toHaveBeenCalledWith({
      topic: "user-activity-events",
      messages: [{ key: event.eventId, value: JSON.stringify(event) }]
    });
  });

  test("processUserEvent enforces idempotency", () => {
    const store = new EventStore();
    const event = createUserEvent({ userId: "user-4", eventType: "LOGIN" });

    const first = processUserEvent(store, event);
    const second = processUserEvent(store, event);

    expect(first.accepted).toBe(true);
    expect(second.accepted).toBe(false);
    expect(store.getAll()).toHaveLength(1);
  });
});
