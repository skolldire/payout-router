# Payout event relay

Publish leased PostgreSQL outbox rows to SQS, then acknowledge the rows. The relay uses go-engine outbox, PostgreSQL, AWS session and queue modules. It runs as a long-lived process with a database role that can claim and acknowledge outbox events.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
PAYOUT_CONFIG=configs/local.yaml GOWORK=off go run .
docker build -t payout-router/relay .
```

Configure the PostgreSQL instance, queue and AWS region in the profile. For local SQS use the emulator credentials and CA. The [root Compose file](../deploy/local/compose.yaml) supplies those settings and starts the relay after migrations and queue setup. Set `PAYOUT_TEST_DATABASE`, `PAYOUT_TEST_SCHEMA` and `PAYOUT_TEST_EMULATOR` to run its outbox redelivery integration test.
