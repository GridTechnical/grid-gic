#!/usr/bin/env bash
# Prune geomag.swarm_l1b (1 Hz) rows older than RETAIN_DAYS, but only for
# (sat_id, UTC day) pairs that already have geomag.swarm_l1m rows, so the
# delete never runs ahead of the rollup. Deletes are irreversible; 1 Hz data
# can be re-downloaded from VirES/ESA.
#
# Limits (all env-overridable):
#   CHUNK_HOURS   hours per DELETE (default 2 = 7,200 rows/sat). PostgREST runs
#                 as "authenticator" with statement_timeout=8s, so one DELETE
#                 must stay small.
#   MAX_SAT_DAYS  sat-days pruned per run (default 60).
#   BUDGET_S      stop starting new sat-days after this many seconds (default 720).
# Fails (non-zero) on any HTTP error or an unparseable Content-Range count.
set -euo pipefail
: "${SUPABASE_URL:?}" "${SUPABASE_SERVICE_KEY:?}"
RETAIN_DAYS="${RETAIN_DAYS:-7}"
CHUNK_HOURS="${CHUNK_HOURS:-2}"
MAX_SAT_DAYS="${MAX_SAT_DAYS:-60}"
BUDGET_S="${BUDGET_S:-720}"

REST="${SUPABASE_URL%/}/rest/v1"
H=(-H "apikey: $SUPABASE_SERVICE_KEY" -H "Authorization: Bearer $SUPABASE_SERVICE_KEY"
   -H "Accept-Profile: geomag" -H "Content-Profile: geomag")
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
start_s=$(date -u +%s)
CUTOFF=$(date -u -d "$RETAIN_DAYS days ago 00:00" +'%Y-%m-%dT%H:%M:%SZ')
iso() { date -u -d "@$1" +'%Y-%m-%dT%H:%M:%SZ'; }

# req METHOD URL [curl args...]: body -> $TMP/body, headers -> $TMP/hdr.
# Exits the script on a transport error or HTTP >= 400.
req() {
  local method=$1 url=$2 code
  shift 2
  code=$(curl -sS --max-time 60 -X "$method" "${H[@]}" "$@" \
    -D "$TMP/hdr" -o "$TMP/body" -w '%{http_code}' "$url")
  if [ "$code" -ge 400 ]; then
    echo "::error::$method $url -> HTTP $code: $(head -c 500 "$TMP/body")" >&2
    exit 1
  fi
}

# Total from the Content-Range header of the last response. The header name is
# matched case-insensitively (Supabase sends lowercase "content-range" over
# HTTP/2). Fails instead of defaulting to 0.
range_total() {
  local v
  v=$(tr -d '\r' < "$TMP/hdr" | sed -n 's|^content-range:[^/]*/\([0-9][0-9]*\)[[:space:]]*$|\1|Ip' | tail -n 1)
  if ! [[ "$v" =~ ^[0-9]+$ ]]; then
    echo "::error::Could not parse a row count from Content-Range. Headers were:" >&2
    cat "$TMP/hdr" >&2
    exit 1
  fi
  echo "$v"
}

first_val() { jq -r --arg c "$1" '.[0][$c] // empty' "$TMP/body"; }

echo "Cutoff: $CUTOFF (1 Hz kept for the last $RETAIN_DAYS days)"
echo "Limits: $CHUNK_HOURS h per DELETE, $MAX_SAT_DAYS sat-days per run, $BUDGET_S s budget"
req GET "$REST/swarm_l1b?select=ts&ts=lt.$CUTOFF&limit=1" -H "Prefer: count=estimated"
older=$(range_total)
echo "swarm_l1b rows older than cutoff (planner estimate): $older"

deleted_total=0
sat_days=0
skipped=0
stop=""
for sat in A B C; do
  [ -n "$stop" ] && break
  # Days before this satellite's first swarm_l1m minute cannot be protected
  # by a rollup, so start there and report what is kept below it.
  req GET "$REST/swarm_l1m?select=minute_ts&sat_id=eq.$sat&order=minute_ts.asc&limit=1"
  first_m=$(first_val minute_ts)
  if [ -z "$first_m" ]; then
    echo "::warning::sat $sat: no swarm_l1m rows at all; no 1 Hz rows deleted for it."
    continue
  fi
  cur_s=$(date -u -d "$(date -u -d "$first_m" +%Y-%m-%d)" +%s)
  req GET "$REST/swarm_l1b?select=ts&sat_id=eq.$sat&ts=lt.$(iso "$cur_s")&limit=1" -H "Prefer: count=estimated"
  kept=$(range_total)
  if [ "$kept" -gt 0 ]; then
    echo "::warning::sat $sat: ~$kept 1 Hz rows before $(iso "$cur_s") have no swarm_l1m rollup and are kept."
  fi

  while :; do
    if [ "$sat_days" -ge "$MAX_SAT_DAYS" ]; then stop="per-run cap of $MAX_SAT_DAYS sat-days"; break; fi
    if [ $(( $(date -u +%s) - start_s )) -ge "$BUDGET_S" ]; then stop="time budget of $BUDGET_S s"; break; fi
    # Next stored 1 Hz day for this sat (index on sat_id, ts), skipping gaps.
    req GET "$REST/swarm_l1b?select=ts&sat_id=eq.$sat&ts=gte.$(iso "$cur_s")&ts=lt.$CUTOFF&order=ts.asc&limit=1"
    ts=$(first_val ts)
    [ -z "$ts" ] && break
    d0_s=$(date -u -d "$(date -u -d "$ts" +%Y-%m-%d)" +%s)
    d1_s=$((d0_s + 86400))
    day=$(date -u -d "@$d0_s" +%Y-%m-%d)
    cur_s=$d1_s

    req GET "$REST/swarm_l1m?select=minute_ts&sat_id=eq.$sat&minute_ts=gte.$(iso "$d0_s")&minute_ts=lt.$(iso "$d1_s")&limit=1"
    if [ -z "$(first_val minute_ts)" ]; then
      echo "::warning::sat $sat $day: no swarm_l1m rows; 1 Hz rows kept."
      skipped=$((skipped + 1))
      continue
    fi

    n_day=0
    for (( c0 = d0_s; c0 < d1_s; c0 += CHUNK_HOURS * 3600 )); do
      c1=$((c0 + CHUNK_HOURS * 3600)); [ "$c1" -gt "$d1_s" ] && c1=$d1_s
      req DELETE "$REST/swarm_l1b?sat_id=eq.$sat&ts=gte.$(iso "$c0")&ts=lt.$(iso "$c1")" \
        -H "Prefer: count=exact,return=minimal"
      n=$(range_total)
      n_day=$((n_day + n))
    done
    deleted_total=$((deleted_total + n_day))
    sat_days=$((sat_days + 1))
    echo "sat $sat $day: deleted $n_day rows (run: $deleted_total rows, $sat_days sat-days, $(( $(date -u +%s) - start_s )) s)"
  done
done

echo "Retention done: deleted $deleted_total rows over $sat_days sat-days; $skipped sat-days kept for missing swarm_l1m."
if [ -n "$stop" ]; then
  echo "::notice::1 Hz retention stopped early ($stop). The rest is pruned on the next runs."
fi
