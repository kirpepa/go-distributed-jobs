#!/bin/sh

API_ADDR="${API_ADDR:-http://localhost:8080}"

section() {
	printf '\n== %s ==\n' "$1"
}

step() {
	printf '-> %s\n' "$1"
}

note() {
	printf '   %s\n' "$1"
}

extract_field() {
	field="$1"
	body="$2"
	value=$(printf '%s' "$body" | sed -n "s/.*\"$field\":\"\\([^\"]*\\)\".*/\\1/p")
	if [ -z "$value" ]; then
		printf 'failed to extract field %s from response:\n%s\n' "$field" "$body" >&2
		exit 1
	fi

	printf '%s\n' "$value"
}

api_json() {
	method="$1"
	path="$2"
	body="${3:-}"

	tmp_file=$(mktemp)
	if [ -n "$body" ]; then
		status_code=$(curl -sS -o "$tmp_file" -w "%{http_code}" \
			-X "$method" "$API_ADDR$path" \
			-H 'Content-Type: application/json' \
			-d "$body")
	else
		status_code=$(curl -sS -o "$tmp_file" -w "%{http_code}" \
			-X "$method" "$API_ADDR$path")
	fi

	response=$(cat "$tmp_file")
	rm -f "$tmp_file"

	case "$status_code" in
	2*)
		printf '%s' "$response"
		;;
	*)
		printf 'request failed: %s %s -> HTTP %s\n%s\n' "$method" "$path" "$status_code" "$response" >&2
		exit 1
		;;
	esac
}
