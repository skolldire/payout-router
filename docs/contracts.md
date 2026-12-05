# System contracts

Each executable is built from its own Go module. There are no imports between these modules. A few small types and connection settings are defined locally so copying one module to an empty directory does not require the workspace. Connection setup and wire representations are local to each process. The two worker modules also carry their own settlement adapter so either can resolve a payout; the shared SQL schema enforces the same ledger invariants for both. Changes to the database, provider or event format must be reviewed against the consumers listed here and verified through the system tests.

| Contract | Producer | Consumers |
| --- | --- | --- |
| Public HTTP `/v1/payouts` and `/v1/payout-batches` | API | Clients and the system test |
| Shared PostgreSQL schema | PostgreSQL setup command | API, dispatcher, reconciler, relay and consumer |
| Provider HTTP submit and evidence | Dispatcher sends `POST /submit` | Simulator |
| Provider HTTP status and absence fence | Reconciler sends `GET /status/{key}` or `POST /reconcile/{key}` | Simulator |
| SQS payout events | Dispatcher and reconciler create outbox rows, relay forwards them | Projection consumer |

The [migration SQL](../deploy/local/migrations/001.sql) owns table names, uniqueness, lease columns and ledger constraints. The API writes intake records and reservations. The dispatcher writes authorizations and send results. The reconciler writes evidence about an already authorized attempt. Both worker roles share the same fenced payout row to serialize settlement or reversal. The relay writes delivery acknowledgements. The consumer independently owns inbox and projection writes. [Local grants](../deploy/local/roles.sql) define those roles.

The PSP protocol binds an idempotency key to a stable fingerprint of the tenant, payout, currency, amount, recipient and reference. Requests carry `X-Provider`. A submit also carries `Idempotency-Key` and a bounded expiry. The reconciler supplies `X-Request-Fingerprint` when it asks the original provider to close an absent key. The provider returns its identity, key, outcome and, where authoritative, fingerprint. Switching the implementation behind a provider identity requires retaining its execution history.

The relay passes the JSON body through SQS with `event_id` and `topic` message attributes. The body has `id`, `tenant`, `payout_id`, `state`, and `version`. The topic is `payout.succeeded`, `payout.failed`, or `payout.unknown`. The logical event ID is stable across broker redelivery and the version fences out older projection updates.

See the [integrity ADR](adr/0001-payout-integrity.md) for the precise transaction boundaries and recovery behavior.
