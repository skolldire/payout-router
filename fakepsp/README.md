# Simulated payment provider

A standalone HTTP process for deterministic payment scenarios. It persists simulated execution outcomes and absence fences in an exclusively locked local journal. It uses the go-engine HTTP server and has no database, Redis or AWS clients.

```sh
GOWORK=off go build ./...
GOWORK=off go test -race ./...
GOWORK=off go run . -provider psp-a -listen 127.0.0.1:18091 -journal ./psp-a.jsonl
```

Start one process per provider, with a distinct journal and port. The [provider protocol](../docs/contracts.md) describes the HTTP requests and evidence.

Build the container image from this module directory with `docker build -t payout-router/fakepsp .`. The [root Compose file](../deploy/local/compose.yaml) connects this image to its local dependencies.
