#!/bin/sh
set -eu

. "$(dirname "$0")/demo-lib.sh"

stamp=$(date +%s)
root_name="demo-dag-root-$stamp"
child_name="demo-dag-child-$stamp"
leaf_name="demo-dag-leaf-$stamp"

section "DAG Flow Demo"
note "API endpoint: $API_ADDR"

step "Creating DAG root definition $root_name"
root_response=$(api_json POST "/definitions" "{\"name\":\"$root_name\",\"job_type\":\"noop\",\"payload\":{\"step\":\"root\"},\"is_active\":true}")
root_definition_id=$(extract_field "id" "$root_response")

step "Creating DAG child definition $child_name"
child_response=$(api_json POST "/definitions" "{\"name\":\"$child_name\",\"job_type\":\"echo\",\"payload\":{\"step\":\"child\"},\"is_active\":true}")
child_definition_id=$(extract_field "id" "$child_response")

step "Creating DAG leaf definition $leaf_name"
leaf_response=$(api_json POST "/definitions" "{\"name\":\"$leaf_name\",\"job_type\":\"noop\",\"payload\":{\"step\":\"leaf\"},\"is_active\":true}")
leaf_definition_id=$(extract_field "id" "$leaf_response")

step "Linking child -> root"
api_json PUT "/definitions/$child_definition_id/dependencies" "{\"parent_definition_ids\":[\"$root_definition_id\"]}" >/dev/null

step "Linking leaf -> child"
api_json PUT "/definitions/$leaf_definition_id/dependencies" "{\"parent_definition_ids\":[\"$child_definition_id\"]}" >/dev/null

step "Creating DAG run from root $root_definition_id"
job_response=$(api_json POST "/jobs" "{\"job_definition_id\":\"$root_definition_id\"}")
root_job_id=$(extract_field "id" "$job_response")
execution_group_id=$(extract_field "execution_group_id" "$job_response")

section "Created Resources"
note "Root definition ID: $root_definition_id"
note "Child definition ID: $child_definition_id"
note "Leaf definition ID: $leaf_definition_id"
note "Root job ID: $root_job_id"
note "Execution group ID: $execution_group_id"

section "Definition DAG Graph"
api_json GET "/debug/definitions/$root_definition_id/dag"
printf '\n'

section "Execution Group Summary"
api_json GET "/execution-groups/$execution_group_id"
printf '\n'

section "Execution Group Jobs"
api_json GET "/execution-groups/$execution_group_id/jobs"
printf '\n'

section "Execution Group Graph"
api_json GET "/debug/execution-groups/$execution_group_id/graph"
printf '\n'
