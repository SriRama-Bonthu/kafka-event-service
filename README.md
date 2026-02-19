# Kafka Event Service

Core event-driven microservice that acts as both a Kafka producer and consumer. It exposes REST endpoints for generating user activity events and querying processed events stored in memory.

## Architecture Overview
- REST API (Express) publishes events to Kafka.
- Kafka consumer processes events with idempotency (by `eventId`).
- In-memory `EventStore` keeps processed events for demo purposes.

## Requirements
- Docker + Docker Compose
- Node.js 20+ (for local runs)

## Setup
1. Clone the repo.
2. Copy environment file:
   ```bash
   cp .env.example .env
   ```
3. Start services:
   ```bash
   docker-compose up --build
   ```

The API will be available at `http://localhost:3000`.

## Environment Variables
- `PORT`: HTTP port for the API (default 3000)
- `KAFKA_BROKERS`: Comma-separated Kafka broker list
- `KAFKA_CLIENT_ID`: Kafka client id
- `KAFKA_TOPIC`: Kafka topic name
- `KAFKA_CONSUMER_GROUP`: Kafka consumer group id
- `LOG_LEVEL`: Logger level (`info`, `debug`, etc.)

## API
### POST /events/generate
Generates and publishes a `UserEvent`.

**Request**
```json
{
  "userId": "user-1",
  "eventType": "LOGIN",
  "payload": { "source": "web" }
}
```

**Response**
```json
{ "eventId": "uuid" }
```

**Status Codes**
- `201` Created
- `400` Bad Request (validation errors)
- `500` Internal Server Error (publish failure)

### GET /events/processed
Returns the list of unique processed events.

**Response**
```json
[
  {
    "eventId": "uuid",
    "userId": "user-1",
    "eventType": "LOGIN",
    "timestamp": "2026-02-17T12:00:00.000Z",
    "payload": { "source": "web" }
  }
]
```

### GET /health
Simple health check for container readiness.

## Tests
Run unit tests:
```bash
docker-compose exec app npm run test:unit
```

Run integration tests:
```bash
docker-compose exec app npm run test:integration
```

Run all tests:
```bash
docker-compose exec app npm test
```

## Local Development (No Docker)
```bash
npm install
npm run start:dev
```

## Notes
- Kafka topic: `user-activity-events`
- Consumer group: `user-activity-consumer-group`
- Idempotency is enforced by `eventId` in the in-memory store.
