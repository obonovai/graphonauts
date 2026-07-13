#!/usr/bin/env bash
#
# Benchmark sweep: run every query in the LDBC SNB catalogue against ONE
# (database, client, mode) combination. Each query is measured as 1 cold run
# plus --runs warm runs (graphonauts default: 10).
#
# Assumes the database container is ALREADY up and the data ALREADY loaded:
#     docker compose -f docker/<db>.compose.yml up -d
#     uv run graphonauts load <db>
# This script only runs benchmarks (the CLI restarts the container itself for
# each cold run). It does not start, load, or stop anything.
#
# Usage:
#   scripts/benchmark_sweep.sh <db> [--client <slug>] [--mode server|client] [--runs N]
#
# Examples:
#   scripts/benchmark_sweep.sh neo4j
#   scripts/benchmark_sweep.sh neo4j --client neomodel --mode client
#   scripts/benchmark_sweep.sh orientdb --client aioorient --runs 10

set -uo pipefail

# --- run from repo root so `uv run` resolves the project ---------------------
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$REPO_ROOT"

DBS=(postgres neo4j memgraph arangodb orientdb dgraph nebulagraph)

# (db:query) pairs to skip entirely -- they exhaust host resources on this setup.
# Postgres Q-G3 is a variable-depth shortest-path recursive CTE that OOM-kills
# Docker Desktop, so it is never run against postgres.
SKIP_PAIRS=(
  "postgres:Q-G3"
)

QUERIES=(
  Q-S1 Q-S2 Q-S3 Q-S4 Q-S5 Q-S6
  Q-M1 Q-M2 Q-M3
  Q-A1 Q-A2 Q-A3 Q-A4 Q-A5 Q-A6 Q-A7
  Q-T1 Q-T2 Q-T3
  Q-G1 Q-G2 Q-G3 Q-G4 Q-G5 Q-G6 Q-G7 Q-G8 Q-G9
)

usage() {
  echo "Usage: $0 <db> [--client <slug>] [--mode server|client] [--runs N]" >&2
  echo "  db:   ${DBS[*]}" >&2
}

DB=""
CLIENT=""
MODE="server"
RUNS=10

while [[ $# -gt 0 ]]; do
  case "$1" in
    --client) CLIENT="${2:-}"; shift 2 ;;
    --mode)   MODE="${2:-}";   shift 2 ;;
    --runs)   RUNS="${2:-}";   shift 2 ;;
    -h|--help) usage; exit 0 ;;
    -*) echo "Unknown flag: $1" >&2; usage; exit 2 ;;
    *)  if [[ -z "$DB" ]]; then DB="$1"; shift
        else echo "Unexpected argument: $1" >&2; usage; exit 2; fi ;;
  esac
done

# --- validate ---------------------------------------------------------------
if [[ -z "$DB" ]]; then usage; exit 2; fi
if [[ "$DB" == "gremlin" ]]; then
  echo "gremlin is load-only; benchmark is not wired for it." >&2; exit 2
fi
valid=0; for d in "${DBS[@]}"; do [[ "$d" == "$DB" ]] && valid=1; done
if [[ "$valid" -ne 1 ]]; then
  echo "Unknown db '$DB'. Choose one of: ${DBS[*]}" >&2; exit 2
fi
if [[ "$MODE" != "server" && "$MODE" != "client" ]]; then
  echo "Unknown mode '$MODE'. Use 'server' or 'client'." >&2; exit 2
fi

echo "Sweep: db=$DB client=${CLIENT:-<default>} mode=$MODE runs=$RUNS queries=${#QUERIES[@]}"

ok=0; failed=0; skipped=0
for q in "${QUERIES[@]}"; do
  is_skip=0
  for s in "${SKIP_PAIRS[@]}"; do [[ "$s" == "$DB:$q" ]] && is_skip=1; done
  if [[ "$is_skip" -eq 1 ]]; then
    echo "=== SKIP $DB / $q (excluded: would exhaust host memory) ==="
    skipped=$((skipped + 1))
    continue
  fi
  echo "=== $DB / ${CLIENT:-<default>} / $q / $MODE (runs=$RUNS) ==="
  if [[ -n "$CLIENT" ]]; then
    uv run graphonauts benchmark "$DB" --client "$CLIENT" --query "$q" --mode "$MODE" --runs "$RUNS"
  else
    uv run graphonauts benchmark "$DB" --query "$q" --mode "$MODE" --runs "$RUNS"
  fi
  if [[ $? -eq 0 ]]; then
    ok=$((ok + 1))
  else
    echo "  !! $q failed or unsupported on $DB — continuing" >&2
    failed=$((failed + 1))
  fi
done

echo "Done. ok=$ok failed/unsupported=$failed skipped=$skipped total=${#QUERIES[@]}"
echo "Aggregate with: uv run graphonauts summarize --db $DB --mode $MODE"
