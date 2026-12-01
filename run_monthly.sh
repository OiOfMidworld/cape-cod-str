#!/usr/bin/env bash
# Monthly Cape Cod STR refresh. Run on the 1st of each month:
#
#   ./run_monthly.sh             # full run: pipeline -> dump -> push to Neon
#   ./run_monthly.sh --no-push   # run pipeline + dump, skip pushing to Neon
#
# Steps:
#   1. Make sure local Postgres (Homebrew postgresql@14) is running
#   2. Run the Prefect pipeline (DOR scrape, MassGIS, Census, dbt run)
#   3. Sanity-check that today's registry snapshot landed
#   4. pg_dump the dashboard tables to cape_cod_str_dashboard.sql
#   5. Load that dump into Neon (what the Streamlit dashboard reads)
#
# Needs NEON_DATABASE_URL in .env. Logs go to logs/monthly_YYYY-MM-DD.log.

set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$REPO"

PUSH=1
[[ "${1:-}" == "--no-push" ]] && PUSH=0

LOCAL_DB="cape_cod_str"
PG_DATA="$(brew --prefix)/var/postgresql@14"
DUMP_FILE="$REPO/cape_cod_str_dashboard.sql"
TODAY="$(date +%F)"
mkdir -p logs
LOG="$REPO/logs/monthly_${TODAY}.log"
exec > >(tee -a "$LOG") 2>&1

step() { printf '\n==> [%s] %s\n' "$(date +%T)" "$*"; }
die()  { printf '\nERROR: %s\n' "$*" >&2; exit 1; }

# Load .env (DATABASE_URL, NEON_DATABASE_URL, CENSUS_API_KEY, ...)
set -a; source "$REPO/.env"; set +a

# ---------------------------------------------------------------- 1. Postgres
step "Checking local Postgres"
if ! pg_isready -q; then
    # After a reboot/crash Postgres can leave a stale postmaster.pid behind
    # whose PID now belongs to some unrelated process, which blocks startup.
    PIDFILE="$PG_DATA/postmaster.pid"
    if [[ -f "$PIDFILE" ]]; then
        OLD_PID="$(head -1 "$PIDFILE")"
        if ! ps -p "$OLD_PID" -o comm= 2>/dev/null | grep -q postgres; then
            echo "Removing stale $PIDFILE (PID $OLD_PID is not postgres)"
            rm -f "$PIDFILE"
        fi
    fi
    brew services restart postgresql@14 >/dev/null 2>&1 || true
    for _ in $(seq 1 30); do pg_isready -q && break; sleep 1; done
    pg_isready -q || die "Local Postgres did not start; see $(brew --prefix)/var/log/postgresql@14.log"
fi
echo "Postgres is up."

# ---------------------------------------------------------------- 2. Pipeline
step "Running pipeline (orchestration/flows.py)"
# shellcheck disable=SC1091
source "$REPO/venv/bin/activate"
python orchestration/flows.py

# ---------------------------------------------------------------- 3. Check
step "Checking today's snapshot"
psql -d "$LOCAL_DB" -Atc "
    select snapshot_date, count(*) from staging.stg_str_registry
    group by 1 order by 1 desc limit 3" | column -t -s '|'
TODAY_COUNT="$(psql -d "$LOCAL_DB" -Atc \
    "select count(*) from staging.stg_str_registry where snapshot_date = '$TODAY'")"
[[ "$TODAY_COUNT" -gt 0 ]] || die "No registry rows for $TODAY - not pushing to Neon."
echo "Registry rows for $TODAY: $TODAY_COUNT"

# ---------------------------------------------------------------- 4. Dump
step "Dumping dashboard tables to $(basename "$DUMP_FILE")"
# Same table set as previous dashboard dumps (the big raw/intermediate tables
# are left out). Listing tables explicitly means the dump only drops/recreates
# these tables - it never touches the schemas themselves on Neon.
DASHBOARD_TABLES=(
    mart.affordability_correlation
    mart.mart_owner_analysis
    mart.mart_str_by_town
    mart.mart_str_growth
    mart.property_str_history
    mart.town_str_summary
    raw.airbnb_listings
    raw.datacapecod_housing
    raw.parcels
    ref.town_name_lookup
    staging.stg_airbnb_listings
    staging.stg_census_acs
    staging.stg_parcels
    staging.stg_str_registry
)
TABLE_ARGS=()
for t in "${DASHBOARD_TABLES[@]}"; do TABLE_ARGS+=(-t "$t"); done
pg_dump -d "$LOCAL_DB" --clean --if-exists --no-owner --no-privileges \
    "${TABLE_ARGS[@]}" -f "$DUMP_FILE"
ls -lh "$DUMP_FILE"

# ---------------------------------------------------------------- 5. Neon
if [[ "$PUSH" -eq 1 ]]; then
    [[ -n "${NEON_DATABASE_URL:-}" ]] || die "NEON_DATABASE_URL not set in .env"
    step "Loading dump into Neon"
    psql "$NEON_DATABASE_URL" -q -v ON_ERROR_STOP=1 --single-transaction -f "$DUMP_FILE" >/dev/null
    echo "Neon now has:"
    psql "$NEON_DATABASE_URL" -Atc "
        select snapshot_date, count(*) from staging.stg_str_registry
        group by 1 order by 1 desc limit 2" | column -t -s '|'
else
    step "Skipping Neon push (--no-push)"
fi

step "Done. Log: $LOG"
