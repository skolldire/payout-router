# payout-router

A Go reference application that accepts single payouts and atomic batches, routes them across three simulated payment providers, reconciles uncertain results, and maintains a PostgreSQL double-entry ledger. The example never moves real money.

## Architectural decisions for payment systems

- **Commit authorization before sending money.** PostgreSQL atomically accepts the order, reserves funds and stores the HTTP receipt. A separate transaction records the provider key and an attempt in `possibly_sent` before any PSP call. Claims use versions and leases to fence stale workers. A lease expiry makes an attempt recoverable. Permission to submit again depends on provider evidence.
- **Route on provider evidence.** An unknown or pending result keeps the reserve and goes to the original provider for reconciliation. A retry needs confirmed non-execution and reuses the same provider key. Failover also requires durable evidence that the original provider cannot execute the earlier submission.
- **Make local effects atomic and delivery replayable.** A result, any ledger resolution and its outbox event commit together. The relay may publish a logical event more than once. The consumer commits its inbox marker and projection together before acknowledging SQS.
- **Keep payment policy in the application.** go-engine provides transaction, retry, admission and messaging primitives. The application decides what counts as PSP evidence and when funds can be released. The six standalone modules make these responsibilities easy to study. The integrity rules apply equally to a worker or a queue-triggered function.

A point-in-time restore can rewind PostgreSQL while the PSP and SQS retain later activity. **Pause dispatch and reconcile the affected interval before reopening sends.** Use the original provider keys, recover missing orders and idempotency receipts from surviving records, and review unmatched or uncertain payments. The [integrity and recovery ADR](docs/adr/0001-payout-integrity.md#reconciliation-after-a-postgresql-restore) details the evidence to collect, how to repair local state, and the conditions for reopening. The recovery procedure is guidance for a production deployment and requires a staging drill.

## Standalone modules

| Module | Trigger | Runtime dependencies |
| --- | --- | --- |
| [api](api/) | HTTP | PostgreSQL |
| [dispatcher](dispatcher/) | Work polling | PostgreSQL, Redis, PSP HTTP |
| [reconciler](reconciler/) | Reconciliation polling | PostgreSQL, PSP HTTP |
| [relay](relay/) | Outbox polling | PostgreSQL, SQS |
| [consumer](consumer/) | SQS receive | PostgreSQL, SQS |
| [fakepsp](fakepsp/) | HTTP | Local execution journal |

Each application has its own `main.go`, `go.mod`, Dockerfile, private packages and run instructions. Schema migration, local SQL setup and SQS provisioning are infrastructure commands in `deploy/local/`. The root workspace groups them for development. `make test` copies each module and runs its build and race tests with `GOWORK=off`. The [system contracts](docs/contracts.md) describe how they interoperate.

## Run locally

Use Docker with Compose v2, Make, and curl on macOS or Linux, including WSL. Each application has its own Dockerfile. Compose starts PostgreSQL, Redis and AWS Emulator, runs the PostgreSQL migration script and SQL role setup, and provisions SQS and its DLQ with the containerized AWS CLI. The API and workers start after their dependencies are ready. Published ports bind to loopback. The emulator package defaults to version `1.0.1046`. For local SQS, the relay, consumer and queue bootstrap share the emulator’s network namespace so they can use its verified loopback endpoint and returned queue URLs.

```sh
make demo
```

In a separate terminal, submit a payout and open its status using the returned ID.

```sh
curl -fsS http://127.0.0.1:18080/v1/payouts \
  -H 'X-Tenant-ID: demo' \
  -H 'Idempotency-Key: order-123' \
  -H 'Content-Type: application/json' \
  -d '{"amount":2500,"currency":"USD","recipient":"alice-test","reference":"ambiguous:order-123"}'

curl -fsS -H 'X-Tenant-ID: demo' http://127.0.0.1:18080/v1/payouts/REPLACE_WITH_ID
```

Submit an all-or-nothing batch using a batch key and one payout key per item.

```sh
curl -fsS http://127.0.0.1:18080/v1/payout-batches \
  -H 'X-Tenant-ID: demo' \
  -H 'Idempotency-Key: invoice-run-7' \
  -H 'Content-Type: application/json' \
  -d '{"payouts":[
    {"idempotency_key":"invoice-7-1","amount":1200,"currency":"USD","recipient":"alice-test","reference":"failover:invoice-7-1"},
    {"idempotency_key":"invoice-7-2","amount":3500,"currency":"COP","recipient":"bob-test","reference":"pending:invoice-7-2"}
  ]}'

curl -fsS -H 'X-Tenant-ID: demo' http://127.0.0.1:18080/v1/payout-batches/REPLACE_WITH_ID
```

The simulation selects scenarios from the part of the reference before the first colon. Use `failover` for A to B, `failover-c` for A to C, `retry` for a one-second server hint, `retry-budget` for a hint beyond the dispatch deadline, `ambiguous` for an execution with a truncated response, `pending` for delayed confirmation, `reject` for definitive non-execution, or `unknown` for manual review. Other references succeed normally. The simulator journals execution outcomes by stable key under `.demo/`. Retain those journals alongside the PostgreSQL volume. The simulator takes an exclusive lock on its journal. The journal file and its containing directory must be on a local filesystem that supports these durability guarantees.

Use Ctrl-C to stop the attached demo. `make local-down` removes the Compose containers and keeps the PostgreSQL volume and simulator journals. Restarting AWS Emulator resets its in-memory queues, so treat it as a disposable integration environment and use fresh queues and payout data when testing from scratch.

## HTTP contract

- `POST /v1/payouts` and `POST /v1/payout-batches` return the committed acceptance receipt with HTTP `202`. Reusing a key with the same decoded fields returns the same receipt. Changing those fields returns `409`. Batch order is part of its fingerprint. A payout key already owned by a different acceptance causes the entire new batch to roll back.
- An unresolved acceptance returns HTTP `503` with instructions to replay the same idempotency key. The batch limit is 100 items and the JSON body limit is 256 KiB. These bounds limit the number of keys and rows locked in one transaction and the time needed for acceptance. Insufficient funds return `422`; all items in the batch roll back.
- Amounts are integers in minor units from 1 through 1,000,000,000,000,000. The demo supports the ISO 4217 codes AUD, BRL, CAD, CHF, COP, EUR, GBP, JPY, MXN, and USD. Funding is provisioned per tenant and currency.
- `GET /v1/payouts/{id}` returns status, ledger entries, and up to 50 attempts. Pass the returned `next_attempt` as `after_attempt` to fetch the next page. `GET /v1/payout-batches/{id}` returns aggregate counts by state. Request errors use Problem Details.
- The reference validates `X-Tenant-ID` and scopes every HTTP query by it. In production, an authentication gateway or middleware must establish the tenant from verified identity claims and authorize it before invocation. The public demo header is suitable only for the loopback profile.

## How work moves

```mermaid
sequenceDiagram
    participant C as Client
    participant API as API
    participant DB as PostgreSQL
    participant W as Dispatcher
    participant A as PSP A
    participant R as Relay
    participant Q as SQS
    C->>API: POST payout with idempotency key
    API->>DB: Accept, reserve, write entries and save receipt
    DB-->>API: Commit
    API-->>C: 202
    W->>DB: Authorize possibly-sent attempt and commit
    W->>A: Submit stable provider key
    A-->>W: Confirmed success
    W->>DB: Commit settlement and outbox
    R->>DB: Claim committed event
    R->>Q: Publish event
    R->>DB: Acknowledge outbox lease
```

```mermaid
sequenceDiagram
    participant W as Dispatcher
    participant DB as PostgreSQL
    participant A as PSP A
    participant B as PSP B
    W->>DB: Authorize attempt on A
    W->>A: Submit
    A-->>W: Confirmed non-execution
    W->>DB: Commit non-execution evidence
    Note over W: Same dispatch deadline across providers
    W->>DB: Authorize attempt on B
    W->>B: Submit
    B-->>W: Confirmed success
    W->>DB: Commit settlement and outbox
```

```mermaid
sequenceDiagram
    participant W as Dispatcher
    participant DB as PostgreSQL
    participant A as PSP A
    participant R as Reconciler
    W->>DB: Authorize possibly-sent attempt
    W->>A: Submit once
    Note over A: Execution committed, response truncated
    W->>DB: Commit unknown, retain reserve
    R->>A: Lookup original stable key
    A-->>R: Early not found
    R->>DB: Retain reserve and schedule lookup
    R->>A: Lookup original stable key
    A-->>R: Confirmed success
    R->>DB: Commit one settlement and outbox
```

See the [transaction and evidence ADR](docs/adr/0001-payout-integrity.md) for state transitions, claim fencing, ledger constraints, retries, retention, and the scope of the double-payment guarantee.

## RDS IAM

`configs/rds.example.yaml` selects published RDS endpoints and enables `verify-full` with the RDS CA bundle. The go-engine RDS provider supplies a fresh authentication token when the driver opens a physical connection. An established connection can remain in the pool past the token's 15-minute login lifetime. Use the standard AWS credential chain and grant each process role only `rds-db:connect` for its database user. Grant `rds_iam` to the corresponding PostgreSQL users and apply object permissions separately. Apply [the migration command](deploy/local/migrate.sh) with a PostgreSQL migration role. On RDS, configure `psql` with the published endpoint, trusted CA, `sslmode=verify-full` and a fresh IAM authentication token.

API, worker, relay and projection consumer have distinct SQL credentials. The relay needs SQS URL lookup and send permissions. The consumer is a separate process with queue URL lookup, receive, delete and visibility permissions. Each process opens its own SQL pool with its own role. AWS Emulator exercises functional behavior and does not establish real IAM policy enforcement. [RDS IAM authentication](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/UsingWithRDS.IAMDBAuth.Connecting.html) · [AWS Emulator security](https://docs.aws.amazon.com/emulator/latest/userguide/security.html)

```sh
make rds-emulator
(cd api && GOWORK=off PAYOUT_TEST_REAL_RDS_CONFIG=/path/to/rds.yaml go test -v ./internal/config -run TestRealRDSIAMPool)
```

The second command is opt-in and uses an already-provisioned database. It checks login, reuse and replacement without migrating or modifying it.

## Verification

```sh
go install golang.org/x/vuln/cmd/govulncheck@v1.10.0
make lint test coverage vuln
make integration
make demo-chaos
```

`make integration` starts the complete topology with Compose and uses Go 1.27.4 and Python 3 on the host. The Go adapter tests run under the race detector. The Python driver checks the running containers through the public API and inspects the resulting SQL state. `make local-down` cleans up the test stack. The PostgreSQL rollback test forces a failure in `Complete` after the outbox write and verifies the rollback of the payout, reserved funds, entries, event and idempotency claim. The lost-commit test injects a client-side error after a real successful commit. Adapter integration tests create isolated PostgreSQL schemas and SQS queues. The system test uses unique tenant IDs in the local database and drives the real HTTP endpoints. `make demo-chaos` runs the 10,000-payout workload with seed `20261205`, two dispatch replicas, two tenants, two currencies, and an independent execution audit for each PSP.

| Evidence | Observed result |
| --- | --- |
| Chaos | 10,000 accepted across the independently built processes, 8,264 succeeded, 858 failed, 878 held for review, 1,673 resolved successes via reconciliation, and zero duplicate executions observed. The system test checked balances and SQS projections. |
| Loopback smoke | Single payout reconciled with one attempt and four entries, a batch succeeded via safe failover, and both outcomes reached the SQL projection through SQS under separate roles |
| Emulator `1.0.1046` | SQS redelivery with a changed broker message ID, one inbox effect, DLQ redrive, and the upstream RDS IAM login/reuse/reconnect check |
| Vulnerability scan | No vulnerabilities found after upgrading `golang.org/x/text` to `v0.41.0` |
| Real AWS | Opt-in check provided. It was not run for this delivery. |

## GitHub Actions

[Verify](.github/workflows/verify.yaml) runs on pushes, pull requests and manual runs. It builds and race-tests each Go module from a temporary copy with `GOWORK=off`, checks workflow and shell syntax, verifies Go module files, and scans for known vulnerabilities with `govulncheck`. Coverage must remain at or above 80% for the API application and domain together and for each of the dispatcher and reconciler application packages.

Integration runs in Docker Compose with PostgreSQL, Redis and AWS Emulator. It exercises the HTTP, PSP and SQS contracts end to end and verifies RDS IAM on the emulator. Select **Run workflow** and enable `chaos` to also run the seeded 10,000-payout simulation. The simulation runs every Monday at 06:23 UTC from the default branch. Compose jobs upload test transcripts and capture container diagnostics on failure. Cleanup runs after each job.

Reproduce the checks locally with `make lint check-modules coverage test vuln`, `make integration rds-emulator`, and `make demo-chaos`. Workflow and shell validation use `actionlint` and `shellcheck -x deploy/local/*.sh`. The CI workflows run against local infrastructure; the opt-in real RDS test remains a separately configured check.

## go-engine modules

| Published module | Contribution |
| --- | --- |
| `retry`, `resilience` at `v0.2.0` | Classification, jitter, server delay hints, a single retry loop, time budgets and per-attempt permit ownership |
| `client`, `httpclient`, `circuitbreaker`, `concurrency`, `ratelimit/redis` at `v0.1.0` | Typed provider operation, bounded HTTP transport, local health isolation, concurrency admission and a shared per-provider quota |
| `database/postgres`, `database/atomic`, `idempotency/postgres`, `outbox/postgres`, `inbox/postgres` at `v0.1.0` | Connection pool, transaction boundary, transactional receipt storage, leased delivery and consumer deduplication |
| `aws/queue` at `v0.2.0`, `aws/core` and `engine/providers/aws/rds` at `v0.1.0` | SQS send and consumption, shared AWS session and per-connection RDS signing |
| `config`, `config/yaml`, `router`, `router/errors`, `health`, `logging` at `v0.1.0` | Validated YAML, HTTP middleware and Problem Details, readiness and structured logging |

Explicit composition roots use the published constructors. The RDS provider brings in `aws/rds` and `engine` transitively. The application omits `engine.Stack`, Parameter Store and Secrets Manager because configuration is supplied by profile and the reference has no external PSP credentials. The dispatcher shares bounded local capacity with one breaker per provider. Dedicated provider lanes are outside the measured demo.
