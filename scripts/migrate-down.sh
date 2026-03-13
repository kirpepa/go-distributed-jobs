#!/bin/sh

set -eu

compose_file="deployments/docker-compose.yml"
env_file=".env"
postgres_service="postgres"
postgres_user="${POSTGRES_USER:-postgres}"
postgres_db="${POSTGRES_DB:-distributed_jobs}"

if [ ! -f "$env_file" ]; then
  env_file=".env.example"
fi

psql_exec() {
  docker compose --env-file "$env_file" -f "$compose_file" exec -T "$postgres_service" \
    psql -U "$postgres_user" -d "$postgres_db" -v ON_ERROR_STOP=1 "$@"
}

psql_exec -c "CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW())"

version="$(psql_exec -At -c "SELECT version FROM schema_migrations ORDER BY version DESC LIMIT 1")"

if [ -z "$version" ]; then
  echo "no applied migrations found"
  exit 0
fi

file="$(find migrations -maxdepth 1 -type f -name "${version}_*.down.sql" | sort | tail -n 1)"

if [ -z "$file" ]; then
  echo "no down migration found for version $version"
  exit 1
fi

echo "rolling back $file"
{
  echo "BEGIN;"
  cat "$file"
  echo "DELETE FROM schema_migrations WHERE version = '$version';"
  echo "COMMIT;"
} | psql_exec
