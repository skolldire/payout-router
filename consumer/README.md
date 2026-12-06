# Payout event consumer

Receive payout events from SQS, deduplicate them by logical event ID and update a PostgreSQL projection. The consumer uses go-engine queue and transactional inbox storage. It acknowledges a message after the inbox marker and projection commit together.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
PAYOUT_CONFIG=configs/local.yaml GOWORK=off go run .
docker build -t payout-router/consumer .
```

Configure the consumer PostgreSQL role, queue and AWS region in the profile. For local SQS use the emulator credentials and CA. The [root Compose file](../deploy/local/compose.yaml) supplies those settings and starts this process independently of the publisher. Set `PAYOUT_TEST_DATABASE`, `PAYOUT_TEST_SCHEMA` and `PAYOUT_TEST_EMULATOR` for the inbox deduplication and DLQ integration test. The [event contract](../docs/contracts.md) connects this process to the relay.
