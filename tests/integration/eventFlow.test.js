const pino = require("pino");
const request = require("supertest");
const { createApp } = require("../../src/app");
const { config } = require("../../src/config");
const { EventStore } = require("../../src/storage/eventStore");
const { createProducer } = require("../../src/kafka/producer");
const { createConsumer, startConsumer } = require("../../src/kafka/consumer");

function waitForCondition(check, { retries = 20, delayMs = 250 } = {}) {
  return new Promise((resolve, reject) => {
    let attempts = 0;

    const runCheck = async () => {
      attempts += 1;

      try {
        const result = await check();
        if (result) {
          return resolve(result);
        }
      } catch (error) {
        if (attempts >= retries) {
          return reject(error);
        }
      }

      if (attempts >= retries) {
        return reject(new Error("Condition not met in time"));
      }

      return setTimeout(runCheck, delayMs);
    };

    runCheck();
  });
}

describe("event flow integration", () => {
  let server;
  let agent;
  let producer;
  let consumer;
  let store;
  const topicSuffix = `${Date.now()}-${Math.floor(Math.random() * 10000)}`;
  const topic = `user-activity-events-test-${topicSuffix}`;
  const consumerGroup = `${config.kafkaConsumerGroup}-test-${topicSuffix}`;

  beforeAll(async () => {
    const logger = pino({ level: "silent" });
    store = new EventStore();

    producer = createProducer({
      kafkaClientId: config.kafkaClientId,
      kafkaBrokers: config.kafkaBrokers
    });

    consumer = createConsumer({
      kafkaClientId: config.kafkaClientId,
      kafkaBrokers: config.kafkaBrokers,
      kafkaConsumerGroup: consumerGroup
    });

    await producer.connect();
    await consumer.connect();

    await startConsumer({
      consumer,
      topic,
      store,
      logger
    });

    const app = createApp({
      eventStore: store,
      producer,
      topic,
      logger
    });

    await new Promise((resolve) => {
      server = app.listen(0, resolve);
    });

    const { port } = server.address();
    agent = request(`http://127.0.0.1:${port}`);
  });

  afterAll(async () => {
    if (server) {
      await new Promise((resolve) => server.close(resolve));
    }

    if (consumer) {
      await consumer.disconnect();
    }

    if (producer) {
      await producer.disconnect();
    }
  });

  test("publishes, consumes, and returns unique events", async () => {
    const payload = {
      userId: "user-10",
      eventType: "LOGIN",
      payload: { source: "integration" }
    };

    const response = await agent.post("/events/generate").send(payload);
    expect(response.status).toBe(201);

    await waitForCondition(() => store.getAll().length === 1);

    const [event] = store.getAll();

    await producer.send({
      topic,
      messages: [{ key: event.eventId, value: JSON.stringify(event) }]
    });

    await waitForCondition(() => store.getAll().length === 1);

    const processed = await agent.get("/events/processed");
    expect(processed.status).toBe(200);
    expect(processed.body).toHaveLength(1);
    expect(processed.body[0]).toMatchObject({
      eventId: event.eventId,
      userId: payload.userId,
      eventType: payload.eventType
    });
  });
});
