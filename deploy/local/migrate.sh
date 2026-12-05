#!/bin/sh
set -eu

cd "$(dirname "$0")"
exec psql -X --set=ON_ERROR_STOP=1 --single-transaction --file=migrations/apply.sql "$@"
