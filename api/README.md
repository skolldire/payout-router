# Payout HTTP API

Accept single payouts and atomic batches, then serve status and ledger views.

| | |
| --- | --- |
| Trigger | HTTP on `127.0.0.1:18080` |
| Dependencies | PostgreSQL pool and atomic transactions, transactional idempotency, YAML config, HTTP router, health and Problem Details. |
| Configuration | The PostgreSQL schema must already exist. Local YAML uses the restricted API role. |

From this directory, build, test and start the module on its own.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
PAYOUT_CONFIG=configs/local.yaml GOWORK=off go run .
```

A configured database and any services listed above must be reachable to run the process. See [system contracts](../docs/contracts.md) for storage ownership and wire compatibility.

Set `PAYOUT_TEST_DATABASE` and `PAYOUT_TEST_SCHEMA` to enable the PostgreSQL integration fixtures. [The root integration target](../Makefile) supplies the runtime endpoints.

Build the container image from this module directory with `docker build -t payout-router/api .`. The [root Compose file](../deploy/local/compose.yaml) connects this image to its local dependencies.
