# shellcheck shell=bash
# Source this file after bootstrapping the official emulator.
payout_emulator_files="${PAYOUT_EMULATOR_FILES:-$PWD/.demo/emulator/.aws/emulator/19297}"
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN AWS_PROFILE AWS_DEFAULT_PROFILE
export AWS_PROFILE=default
export AWS_SHARED_CREDENTIALS_FILE="$payout_emulator_files/emulator_credentials"
export AWS_CONFIG_FILE=/dev/null
export AWS_CA_BUNDLE="$payout_emulator_files/ca.pem"
export AWS_ENDPOINT_URL=https://127.0.0.1:19297
export AWS_REGION=us-east-1 AWS_DEFAULT_REGION=us-east-1 AWS_EC2_METADATA_DISABLED=true
