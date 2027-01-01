#!/usr/bin/env bash
# The fixture operator provisions objects. The Hub has separate credentials.
set -euo pipefail
umask 077
test -f docker/compose.yaml || { echo "Run from the repository root" >&2; exit 2; }
command -v docker >/dev/null
command -v python3 >/dev/null
mkdir -p .local
fixture=${ZCDC_FIXTURE:-demo}
[[ $fixture =~ ^[a-z0-9_]+$ ]] || { echo "Invalid fixture name" >&2; exit 2; }
project=".local/$fixture-project"
env_file=".local/$fixture.env"
stack() { docker compose -f docker/compose.yaml -p "$name" "$@"; }
if [[ "${1:-}" == up ]]; then
  if [[ -e "$project" ]]; then
    echo "Demo already allocated. Run bash scripts/demo.sh down before starting another." >&2
    exit 1
  fi
  name="zcdc-$(python3 -c 'import secrets; print(secrets.token_hex(6))')"
  (set -C; printf '%s\n' "$name" > "$project")
  if [[ "${2:-}" == full ]]; then
    stack --profile full up --wait -d --wait-timeout 240
  else
    stack up --wait -d --wait-timeout 120
  fi
  stack exec -T pg psql -X -v ON_ERROR_STOP=1 -U postgres demo < docker/init.sql
  pg=$(stack port pg 5432)
  {
    echo "export SOURCE_URL=postgresql://observer:demo@${pg}/demo"
    echo "export PG_TARGET_URL=postgresql://publisher:demo@${pg}/demo"
  } >"$env_file"
  if [[ "${2:-}" == full ]]; then
    stack exec -T mysql mysql -uroot -pdemo demo < docker/init-mysql.sql
    {
      echo "export MYSQL_URL=mysql://observer:demo@$(stack port mysql 3306)/demo"
      echo "export SEARCH_URL=http://$(stack port search 9200)"
      echo "export WAREHOUSE_URL=http://demo:demo@$(stack port warehouse 8123)"
    } >>"$env_file"
    bash docker/init-http.sh
  fi
  echo "Demo ready. Run source $env_file"
  exit 0
fi
name=$(cat "$project")
[[ $name =~ ^zcdc-[0-9a-f]{12}$ ]] || exit 2
case "${1:-}" in
  down)
    stack --profile full down -v
    if [[ -f "$env_file" ]]; then mv "$env_file" ".local/${name}.env"; fi
    mv "$project" ".local/${name}.closed"
    ;;
  sql) shift; stack exec -T pg psql -X -v ON_ERROR_STOP=1 -U postgres demo "$@" ;;
  mysql) shift; stack exec -T mysql mysql -uroot -pdemo demo "$@" ;;
  warehouse) shift; stack exec -T warehouse clickhouse-client --user demo --password demo --database demo "$@" ;;
  *) echo "Use up [full], sql, mysql, warehouse, or down" >&2; exit 2 ;;
esac
