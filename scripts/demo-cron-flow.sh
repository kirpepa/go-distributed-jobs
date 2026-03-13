#!/bin/sh
set -eu

. "$(dirname "$0")/demo-lib.sh"

stamp=$(date +%s)
definition_name="demo-cron-root-$stamp"

section "Cron Flow Demo"
note "API endpoint: $API_ADDR"

step "Creating cron root definition $definition_name"
definition_response=$(api_json POST "/definitions" "{\"name\":\"$definition_name\",\"job_type\":\"noop\",\"cron_expression\":\"*/1 * * * *\",\"payload\":{\"message\":\"cron-demo\"},\"max_retries\":1,\"retry_backoff_sec\":10,\"is_active\":true}")
definition_id=$(extract_field "id" "$definition_response")

section "Created Resource"
note "Definition ID: $definition_id"

section "Definition Response"
printf '%s\n' "$definition_response"

section "What To Watch Next"
note "Keep scheduler and worker running."
note "Wait for the next minute boundary."
note "curl \"$API_ADDR/definitions?root_only=true&limit=20&offset=0\""
note "curl \"$API_ADDR/jobs?definition_id=$definition_id&limit=20&offset=0\""
note "curl $API_ADDR/debug/scheduler/leader"
note "curl $API_ADDR/debug/outbox?status=pending&limit=20&offset=0"
