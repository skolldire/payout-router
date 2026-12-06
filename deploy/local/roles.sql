DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='payout_api') THEN
        CREATE ROLE payout_api LOGIN PASSWORD 'payout-local-api';
        CREATE ROLE payout_worker LOGIN PASSWORD 'payout-local-worker';
        CREATE ROLE payout_relay LOGIN PASSWORD 'payout-local-relay';
        CREATE ROLE payout_consumer LOGIN PASSWORD 'payout-local-consumer';
    END IF;
END $$;

GRANT USAGE ON SCHEMA public TO payout_api,payout_worker,payout_relay,payout_consumer;
GRANT SELECT ON balances,payout_batches,payouts,attempts,ledger_entries,idempotency_keys TO payout_api;
GRANT UPDATE(available) ON balances TO payout_api;
GRANT INSERT ON payout_batches,payouts,ledger_movements,ledger_entries,idempotency_keys TO payout_api;
GRANT UPDATE ON idempotency_keys TO payout_api;
GRANT SELECT,INSERT ON outbox TO payout_api;

GRANT SELECT ON payouts,attempts,provider_requests,local_rejections,balances,outbox TO payout_worker;
GRANT UPDATE ON payouts,attempts TO payout_worker;
GRANT UPDATE(available) ON balances TO payout_worker;
GRANT INSERT ON attempts,provider_requests,local_rejections,ledger_movements,ledger_entries,outbox TO payout_worker;
GRANT SELECT ON ledger_entries TO payout_worker;
GRANT USAGE,SELECT ON SEQUENCE attempts_id_seq TO payout_worker;

-- FOR UPDATE in go-engine's outbox writer only requires one updateable column.
GRANT UPDATE(last_error) ON outbox TO payout_api,payout_worker;
GRANT SELECT ON outbox TO payout_relay;
GRANT UPDATE(state,attempt,owner_token,available_us,lease_until_us,terminal_us,last_error) ON outbox TO payout_relay;
GRANT SELECT,INSERT ON inbox TO payout_consumer;
-- The inbox lookup also locks rows to compare replay fingerprints.
GRANT UPDATE(expires_us) ON inbox TO payout_consumer;
GRANT SELECT,INSERT,UPDATE ON payout_projection TO payout_consumer;

INSERT INTO tenants VALUES ('demo') ON CONFLICT DO NOTHING;
INSERT INTO balances VALUES ('demo','USD',1000000),('demo','COP',1000000) ON CONFLICT DO NOTHING;
