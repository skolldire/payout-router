# Local startup commands

Docker Compose runs infrastructure setup before starting the application containers. PostgreSQL must be healthy before `migrate.sh` runs. That script uses `psql` to take the existing advisory lock and apply the versioned schema if needed in one transaction. The role setup runs next. The AWS CLI container runs `bootstrap-sqs.sh` to create the SQS queue and DLQ. Both the relay and consumer wait for the required setup commands.

Run the full stack with `make demo` from the repository root. Run its end-to-end tests with `make integration`.
