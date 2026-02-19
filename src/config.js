const dotenv = require("dotenv");

dotenv.config();

const config = {
  port: parseInt(process.env.PORT || "3000", 10),
  kafkaBrokers: (process.env.KAFKA_BROKERS || "localhost:9092")
    .split(",")
    .map((broker) => broker.trim())
    .filter(Boolean),
  kafkaClientId: process.env.KAFKA_CLIENT_ID || "user-activity-service",
  kafkaTopic: process.env.KAFKA_TOPIC || "user-activity-events",
  kafkaConsumerGroup:
    process.env.KAFKA_CONSUMER_GROUP || "user-activity-consumer-group",
  logLevel: process.env.LOG_LEVEL || "info"
};

module.exports = { config };
