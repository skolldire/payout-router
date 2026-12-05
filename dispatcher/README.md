# Payout dispatcher

Claim eligible payouts, authorize each physical attempt and route across payment providers.

| | |
| --- | --- |
| Trigger | Periodic PostgreSQL work claims |
| Dependencies | PostgreSQL atomic transactions, Redis quota, bounded HTTP transport, circuit breaker, concurrency and resilience/retry. |
| Configuration | Use the worker SQL role, a Redis endpoint and provider URLs in the dispatch order. The module writes durable attempt evidence and result events. |

From this directory, build, test and start the module on its own.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
PAYOUT_CONFIG=configs/local.yaml GOWORK=off go run .
```

A configured database and any services listed above must be reachable to run the process. See [system contracts](../docs/contracts.md) for storage ownership and wire compatibility.

Set `PAYOUT_TEST_DATABASE` and `PAYOUT_TEST_SCHEMA` to enable the PostgreSQL integration fixtures. [The root integration target](../Makefile) supplies the runtime endpoints.

Build the container image from this module directory with `docker build -t payout-router/dispatcher .`. The [root Compose file](../deploy/local/compose.yaml) connects this image to its local dependencies.
