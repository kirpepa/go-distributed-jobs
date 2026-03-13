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

existing_definition_table="$(psql_exec -At -c "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = 'job_definitions' LIMIT 1")"
if [ "$existing_definition_table" = "1" ]; then
  psql_exec -c "INSERT INTO schema_migrations (version) VALUES ('000001') ON CONFLICT (version) DO NOTHING"
fi

existing_timeout_column="$(psql_exec -At -c "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'job_definitions' AND column_name = 'timeout_seconds' LIMIT 1")"
if [ "$existing_timeout_column" = "1" ]; then
  psql_exec -c "INSERT INTO schema_migrations (version) VALUES ('000002') ON CONFLICT (version) DO NOTHING"
fi

existing_outbox_claim_column="$(psql_exec -At -c "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'outbox' AND column_name = 'claimed_at' LIMIT 1")"
if [ "$existing_outbox_claim_column" = "1" ]; then
  psql_exec -c "INSERT INTO schema_migrations (version) VALUES ('000003') ON CONFLICT (version) DO NOTHING"
fi

existing_job_cancel_column="$(psql_exec -At -c "SELECT 1 FROM information_schema.columns WHERE table_schema = 'public' AND table_name = 'job_instances' AND column_name = 'cancel_requested_at' LIMIT 1")"
if [ "$existing_job_cancel_column" = "1" ]; then
  psql_exec -c "INSERT INTO schema_migrations (version) VALUES ('000004') ON CONFLICT (version) DO NOTHING"
fi

files="$(find migrations -maxdepth 1 -type f -name '*.up.sql' | sort)"

if [ -z "$files" ]; then
  echo "no up migrations found"
  exit 0
fi

for file in $files; do
  version="$(basename "$file" .up.sql | cut -d_ -f1)"
  applied="$(psql_exec -At -c "SELECT 1 FROM schema_migrations WHERE version = '$version' LIMIT 1")"

  if [ "$applied" = "1" ]; then
    echo "skipping $file"
    continue
  fi

  echo "applying $file"
  {
    echo "BEGIN;"
    cat "$file"
    echo "INSERT INTO schema_migrations (version) VALUES ('$version');"
    echo "COMMIT;"
  } | psql_exec
done
