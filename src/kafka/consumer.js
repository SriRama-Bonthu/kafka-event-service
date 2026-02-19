const { Kafka } = require("kafkajs");
const { isValidUserEvent, processUserEvent } = require("../services/eventService");

function createConsumer(config) {
  const kafka = new Kafka({
    clientId: config.kafkaClientId,
    brokers: config.kafkaBrokers
  });

  return kafka.consumer({
    groupId: config.kafkaConsumerGroup
  });
}

async function startConsumer({
  consumer,
  topic,
  store,
  logger
}) {
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ message }) => {
      const value = message.value ? message.value.toString() : "";

      try {
        const parsed = JSON.parse(value);

        if (!isValidUserEvent(parsed)) {
          logger.warn({ value }, "Invalid event message received");
          return;
        }

        const result = processUserEvent(store, parsed);

        if (result.accepted) {
          logger.info(
            {
              eventId: parsed.eventId,
              userId: parsed.userId,
              eventType: parsed.eventType
            },
            "Processed user event"
          );
        } else if (result.reason === "duplicate") {
          logger.info(
            { eventId: parsed.eventId },
            "Duplicate event ignored"
          );
        }
      } catch (error) {
        logger.error({ err: error, value }, "Failed to process message");
      }
    }
  });
}

module.exports = { createConsumer, startConsumer };
