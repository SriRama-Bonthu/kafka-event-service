const http = require("http");
const pino = require("pino");
const { config } = require("./config");
const { createApp } = require("./app");
const { EventStore } = require("./storage/eventStore");
const { createProducer } = require("./kafka/producer");
const { createConsumer, startConsumer } = require("./kafka/consumer");

async function startService() {
	const logger = pino({ level: config.logLevel });
	const eventStore = new EventStore();

	const producer = createProducer({
		kafkaClientId: config.kafkaClientId,
		kafkaBrokers: config.kafkaBrokers
	});

	const consumer = createConsumer({
		kafkaClientId: config.kafkaClientId,
		kafkaBrokers: config.kafkaBrokers,
		kafkaConsumerGroup: config.kafkaConsumerGroup
	});

	await producer.connect();
	await consumer.connect();

	await startConsumer({
		consumer,
		topic: config.kafkaTopic,
		store: eventStore,
		logger
	});

	const app = createApp({
		eventStore,
		producer,
		topic: config.kafkaTopic,
		logger
	});

	const server = http.createServer(app);

	await new Promise((resolve) => {
		server.listen(config.port, resolve);
	});

	logger.info({ port: config.port }, "Service started");

	const shutdown = async (signal) => {
		logger.info({ signal }, "Shutting down");

		await new Promise((resolve) => server.close(resolve));

		await Promise.allSettled([
			producer.disconnect(),
			consumer.disconnect()
		]);

		process.exit(0);
	};

	process.on("SIGINT", shutdown);
	process.on("SIGTERM", shutdown);
}

startService().catch((error) => {
	// Fail fast on startup errors so container restarts can recover.
	// eslint-disable-next-line no-console
	console.error("Service failed to start", error);
	process.exit(1);
});
