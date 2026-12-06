# Payout reconciler

Resolve uncertain attempts against the original PSP and settle or reverse only with durable evidence.

| | |
| --- | --- |
| Trigger | Periodic PostgreSQL reconciliation claims |
| Dependencies | PostgreSQL atomic transactions and bounded HTTP lookups built with go-engine resilience. |
| Configuration | Use the worker SQL role and URLs for the original providers. The visibility window controls when the provider can close a missing key. |

From this directory, build, test and start the module on its own.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
PAYOUT_CONFIG=configs/local.yaml GOWORK=off go run .
```

A configured database and any services listed above must be reachable to run the process. See [system contracts](../docs/contracts.md) for storage ownership and wire compatibility.

Set `PAYOUT_TEST_DATABASE` and `PAYOUT_TEST_SCHEMA` to enable the PostgreSQL integration fixtures. [The root integration target](../Makefile) supplies the runtime endpoints.

Build the container image from this module directory with `docker build -t payout-router/reconciler .`. The [root Compose file](../deploy/local/compose.yaml) connects this image to its local dependencies.
