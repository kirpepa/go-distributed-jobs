#!/bin/sh
set -eu

. "$(dirname "$0")/demo-lib.sh"

stamp=$(date +%s)
definition_name="demo-manual-noop-$stamp"

section "Manual Flow Demo"
note "API endpoint: $API_ADDR"

step "Creating definition $definition_name"
definition_response=$(api_json POST "/definitions" "{\"name\":\"$definition_name\",\"job_type\":\"noop\",\"payload\":{\"message\":\"manual-demo\"},\"max_retries\":2,\"retry_backoff_sec\":5,\"is_active\":true}")
definition_id=$(extract_field "id" "$definition_response")

step "Creating manual job for definition $definition_id"
job_response=$(api_json POST "/jobs" "{\"job_definition_id\":\"$definition_id\"}")
job_id=$(extract_field "id" "$job_response")
execution_group_id=$(extract_field "execution_group_id" "$job_response")

section "Created Resources"
note "Definition ID: $definition_id"
note "Job ID: $job_id"
note "Execution Group ID: $execution_group_id"

section "Initial Job Response"
printf '%s\n' "$job_response"

section "Useful Follow-up"
note "curl $API_ADDR/jobs/$job_id"
note "curl \"$API_ADDR/jobs?execution_group_id=$execution_group_id&limit=20&offset=0\""
note "curl $API_ADDR/execution-groups/$execution_group_id"
note "curl $API_ADDR/debug/execution-groups/$execution_group_id/graph"
