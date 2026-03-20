# Bet Settlement Gateway

Bet Settlement Gateway is a self-contained Spring Boot service that accepts sports event outcomes, publishes them to Kafka, matches bets by `eventId`, and settles the matching bets.

The default runtime is intentionally easy to review:
- embedded Kafka starts automatically
- H2 runs in memory
- Liquibase YAML creates and seeds the bet table
- the RocketMQ producer is replaced with the assignment-allowed mocked substitute that logs the payload and continues the flow in process

## Tech stack

- Java 17
- Spring (Boot, JPA, Kafka)
- H2
- Liquibase
- JUnit 5, Mockito, Awaitility

## Project notes

- The assignment defines a bet with `Bet ID`, `User ID`, `Event ID`, `Event Market ID`, `Event Winner ID`, and `Bet Amount`.
- This implementation keeps that wording in the current `Bet` model.
- The `state` field on a stored bet is an internal implementation detail, not an original assignment input field.
  - `UNSETTLED`: eligible for settlement
  - `SETTLING`: already claimed for downstream handoff
  - `SETTLED`: finalized

## Build, test and package

```bash
./mvnw clean package
```

## Run the application

Build and start the self-contained app:

```bash
java -jar target/bet-settlement.jar
```

Default local behavior:
- HTTP port: `8084`
- Kafka: embedded automatically when `spring.kafka.bootstrap-servers` is not provided
- Database: embedded H2 in memory

If you provide `spring.kafka.bootstrap-servers`, the app uses that external Kafka broker instead of the embedded one.

## API Example

Submit an event outcome:

```bash
curl -i -X POST http://localhost:8084/api/event-outcomes \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "event-1",
    "eventName": "Kaizer Chiefs vs Orlando Pirates",
    "eventWinnerId": "kaizer-chiefs"
  }'
```

Expected response:

```http
HTTP/1.1 202 Accepted
```

```json
{
  "status": "ACCEPTED",
  "eventId": "event-1"
}
```

Validation example:

```bash
curl -i -X POST http://localhost:8084/api/event-outcomes \
  -H 'Content-Type: application/json' \
  -d '{
    "eventId": "",
    "eventName": " ",
    "eventWinnerId": null
  }'
```

Expected result: `400 Bad Request`

## Seed data

The app starts with these bets:

For local review, the seeded IDs can be read as:
- `event-1`: Kaizer Chiefs vs Orlando Pirates
- `event-2`: Al Ahly vs Zamalek

| Bet ID | User ID | Event ID | Event Market ID | Event Winner ID | Bet Amount | State |
|---|---|---|---|---|---:|---|
| `bet-1` | `user-1` | `event-1` | `full-time-result` | `kaizer-chiefs` | 25.00 | `UNSETTLED` |
| `bet-2` | `user-2` | `event-1` | `full-time-result` | `orlando-pirates` | 50.00 | `UNSETTLED` |
| `bet-3` | `user-3` | `event-2` | `full-time-result` | `al-ahly` | 10.00 | `UNSETTLED` |
| `bet-4` | `user-4` | `event-1` | `full-time-result` | `orlando-pirates` | 75.00 | `SETTLED` |

If you submit an outcome for `event-1`, the expected effect is:
- `bet-1` becomes `SETTLED`
- `bet-2` becomes `SETTLED`
- `bet-3` remains unchanged
- `bet-4` stays `SETTLED`

## Current limitations

- Kafka is real in the application flow, but it runs as embedded Kafka by default for local execution.
- The RocketMQ side is a mocked substitute, not a live RocketMQ broker integration.
- Persistence is intentionally in-memory H2 for homework simplicity.
