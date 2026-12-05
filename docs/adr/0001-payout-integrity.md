# ADR 0001 — Durable payout authorization and evidence

## Scope

PostgreSQL is the source of truth for acceptance, reserves, provider authorization, results and outgoing events. The app owns the ports. The domain packages use the standard library. SQL, AWS and go-engine types stay inside adapters and composition roots.

## Transactions and invariants

Writes use `READ COMMITTED` and explicit row ownership. The payout detail query uses a read-only repeatable-read transaction for a coherent view of status, attempts and entries.

| Unit | Commit boundary and mechanism | Evidence in tests |
| --- | --- | --- |
| Acceptance | One `atomic.Pool.Tx` calls `idempotencypostgres.New(tx, cfg)`, claims the scoped key, inserts the payout or batch, reserves money with a conditional update, appends entries, optionally appends the transition event with `outboxpostgres.NewWriter(tx, cfg)`, and stores the receipt with `Complete`. The API returns `202` after commit. | Parallel HTTP replay, changed-body conflict, parallel insufficient funds, atomic batch conflicts, and rollback with a PostgreSQL trigger after the outbox write. |
| Authorization | A fenced claim is locked and checked against the database clock. The transaction records the stable provider identity and an attempt in `possibly_sent` before the physical call. A partial unique index permits only one open attempt. | Competing claim recovery and stale completion tests. |
| Result | A fenced transaction records evidence, updates payout state, settles or reverses when appropriate, and appends an outbox event. An attempt in `possibly_sent`, `pending` or `unknown` retains the reserve. | Incomplete HTTP response, early missing status, settlement rollback, single resolution, stable retries and the seeded scenario. |
| Consumer | The inbox marker and projection update commit together. Acknowledgement follows commit. The projection uses event sequence to survive reordering. | SQS redelivery with different message IDs, one SQL effect, and DLQ redrive. |

The idempotency store encodes the tenant and operation as a validated tenant followed by a slash and a fixed operation name. Its primary key pairs this scope with the request key. SHA-256 covers the decoded order fields and batch order. Batch acceptance claims payout keys in deterministic order, then locks balances in sorted currency order. Available balances cannot go below zero. PostgreSQL arithmetic rejects overflow, and all payout amounts have explicit bounds. Every ledger movement has two currency-matched entries and a zero sum at commit. Tenant-scoped foreign keys prevent cross-tenant entries, and a deferred constraint trigger checks the balance. An immutable movement has a reservation or resolution phase. The unique resolution phase prevents both duplicate settlement and a conflicting reversal. Accounting corrections require separate compensating postings under an explicit operator policy. The reference exposes no editing endpoint for posted entries.

When acceptance loses the commit response, `atomic.ErrCommitOutcomeUnknown` triggers a fresh, bounded, read-only lookup by its idempotency identity. An existing completed receipt is returned. If the outcome remains unresolved, the API returns HTTP 503 and directs the caller to replay the same idempotency key. SQL transaction retry is bounded and applies only to PostgreSQL's confirmed serialization or deadlock aborts. An uncertain send authorization is never used as permission for physical I/O. Recovery follows its durable attempt identity. A result write error after I/O leaves the attempt for reconciliation. Redis, SQS and PSP network calls stay outside SQL transactions.

## Routing and recovery

| Evidence | Attempt and payout behavior |
| --- | --- |
| Admitted to submit | Persist `possibly_sent` and claim version. Bind the provider key to tenant, payout, provider, and a stable payload fingerprint. |
| Definitively not executed, retryable | Persist `not_executed`. The wrapper classifies `DecisionRetry` and may retry with the same key. On exhaustion, a different provider is eligible within the original deadline. |
| Pending or ambiguous | Use `DecisionReconcile`; record `pending` or `unknown`. A wrapped reconciliation sentinel terminates the entire dispatch. |
| Success | Confirm the key and payload fingerprint. Settle once and write `payout.succeeded`. |
| Definitive non-executing rejection | Stop, reverse, and write `payout.failed`. Exhaustion across routes can also reverse if every possible submission is proven unexecuted. |
| Local breaker, concurrency or quota rejection | Record local rejection without a PSP attempt. Route to another candidate while the dispatch deadline permits. If capacity is unavailable across routes, release the claim and requeue. |
| Reconciler sees early or inconclusive absence | Preserve the reserve and the original provider binding. |
| Reconciler obtains authoritative absence | Persist `not_executed` and requeue for another provider. After the visibility window, the reconciler asks the original provider to close the key if absent. The simulator serializes this operation against submission and syncs a non-execution record before confirming absence. A later submit with that key is rejected, including after restart. |
| Reconciliation window expires | Enter `manual_review`, retain the reserve and publish `payout.unknown` if one has not already been retained. An operator can investigate the original provider and requeue for reconciliation after gathering evidence. |

After crash or panic, a lease expiring with a `possibly_sent` attempt routes to the reconciler. Expiry alone does not authorize retry. An expired dispatch with no open attempt may be reclaimed by the dispatcher. Workers lock the payout row before checking lease expiration against the database clock. They validate the claim version, payout state, immutable payload and attempt identity before recording a result. The simulator keeps its execution history durable across demo process restarts. The simulated absence contract depends on keeping that history with the payout database. The simulator exclusively locks its journal while open. The HTTP adapter and the simulator both check the configured provider identity. The local profile shares one host clock. Its visibility window exceeds the submission deadline by a configured margin to cover clock skew and status propagation.

`resilience.Wrap` owns the attempt loop and releases the permit during backoff. The hint parser accepts delay seconds or HTTP dates. `retry.WithRetryAfter` makes the delay at least the larger of the jittered backoff and server hint. An exhausted retry budget preserves the last error. A hint on an ambiguous response does not change the classification. The wrapper admits local concurrency and invokes the per-PSP breaker before the operation. Redis is called once inside the admitted operation, before the authorization transaction, so breaker rejections consume no quota. An admission debit remains spent if subsequent SQL authorization fails. The Redis client disables automatic retries for the mutating token bucket. An unavailable Redis instance stops submission; leased work remains recoverable. The transport disables redirects and removes the POST body replay function.

A balanced ledger and one local settlement do not establish a global exactly-once payment guarantee. That guarantee also requires the provider's key to be bound to a stable payload and for success, rejection, and absence evidence to be reliable. Eventual consistency and a potentially late remote execution both invalidate early absence as failover evidence. The chaos audit checks actual simulated executions across all providers, independently of PostgreSQL state.

## Event delivery and retention

Events use a logical ID derived from tenant, payout and event type. The outbox relay claims in PostgreSQL, sends to SQS, and then writes the acknowledgement. An acknowledgement failure can produce another SQS message with a new `MessageId`. The projection deduplicates by consumer and tenant-scoped logical event ID, checks its fingerprint, and acknowledges SQS only after its transaction completes.

The demo retains HTTP and inbox records for the lifetime of the dataset and runs no cleanup jobs. Operators may archive acknowledged outbox rows after 30 days for terminal payouts while preserving idempotency and inbox markers; queued, uncertain and parked work must stay recoverable. Historical event replay during dataset retention remains deduplicated. A new dataset has no prior deduplication history, so restore markers with the corresponding payout state before replay. DLQ redrive is an operator action.

Passwords in local YAML are disposable loopback credentials. AWS credentials are supplied by the emulator or standard AWS chain. Runtime logs omit recipient data and credential material. Provider audit data belongs to the loopback simulator. The RDS IAM profile checks the published hostname and trusts the supplied RDS CA with full hostname verification.
