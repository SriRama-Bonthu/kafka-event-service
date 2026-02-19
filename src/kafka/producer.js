const { Kafka } = require("kafkajs");

function createProducer(config) {
  const kafka = new Kafka({
    clientId: config.kafkaClientId,
    brokers: config.kafkaBrokers
  });

  return kafka.producer({
    retry: {
      retries: 5
    }
  });
}

module.exports = { createProducer };
