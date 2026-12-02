#!/usr/bin/env bash
#
# db-budget.sh checks the PostgreSQL connection budget for every Nonoka IM
# process pool and prints the matching PgBouncer server-pool math.
#
# Each Go process opens its own database/sql pool. max_open_conns is an upper
# bound per process, not a reservation, but a burst across all replicas can
# still exhaust PostgreSQL max_connections. Keep the sum below 70% of the
# database limit so superuser, migration, monitoring and autovacuum sessions
# retain headroom.
#
# The script parses max_open_conns without yq so it works in CI and on hosts
# with only awk. Run ./scripts/db-budget.sh --help for the formulas and flags.

set -euo pipefail

SCRIPT_DIR=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
ROOT_DIR=$(cd -- "$SCRIPT_DIR/.." && pwd)

CONFIG_DIR="${DB_BUDGET_CONFIG_DIR:-$ROOT_DIR/configs}"
PROFILE="${DB_BUDGET_PROFILE:-scale}"
POSTGRES_MAX_CONNECTIONS="${POSTGRES_MAX_CONNECTIONS:-500}"
SAFETY_PERCENT="${DB_BUDGET_SAFETY_PERCENT:-70}"

GATEWAY_REPLICAS="${GATEWAY_REPLICAS:-2}"
MSGWORKER_REPLICAS="${MSGWORKER_REPLICAS:-3}"
AGENT_WORKER_REPLICAS="${AGENT_WORKER_REPLICAS:-1}"
BOT_WORKER_REPLICAS="${BOT_WORKER_REPLICAS:-1}"

PGBOUNCER_INSTANCES="${PGBOUNCER_INSTANCES:-1}"
PGBOUNCER_DEFAULT_POOL_SIZE="${PGBOUNCER_DEFAULT_POOL_SIZE:-25}"
PGBOUNCER_RESERVE_POOL_SIZE="${PGBOUNCER_RESERVE_POOL_SIZE:-10}"
PGBOUNCER_MAX_DB_CONNECTIONS="${PGBOUNCER_MAX_DB_CONNECTIONS:-100}"
PGBOUNCER_MAX_USER_CONNECTIONS="${PGBOUNCER_MAX_USER_CONNECTIONS:-100}"
PGBOUNCER_MAX_CLIENT_CONN="${PGBOUNCER_MAX_CLIENT_CONN:-1000}"

die() {
	printf 'db-budget: %s\n' "$*" >&2
	exit 2
}

usage() {
	cat <<'EOF'
Usage: scripts/db-budget.sh [options]

Checks the sum of per-process PostgreSQL pools against max_connections and
prints PgBouncer server-pool sizing. Exit status is 1 when the total is above
the safety line (70% of max_connections by default), 2 on invalid input.

Replica overrides (defaults follow the scale demo):
  --gateway N                 gateway replicas (default 2)
  --msgworker N               msgworker replicas (default 3)
  --agent-worker N            agent-worker replicas (default 1)
  --bot-worker N              bot-worker replicas (default 1)

Budget and config options:
  --postgres-max-connections N   PostgreSQL max_connections (default 500)
  --safety-percent N             safety line percent (default 70)
  --profile scale|docker         gateway/msgworker config profile (default scale)
  --gateway-config PATH          override the gateway YAML path
  --msgworker-config PATH        override the msgworker YAML path
  --config-dir DIR               directory for the default config files

PgBouncer sizing options (all are per pooler instance):
  --pgbouncer-instances N        number of PgBouncer instances (default 1)
  --default-pool-size N          PgBouncer default_pool_size (default 25)
  --reserve-pool-size N          PgBouncer reserve_pool_size (default 10)
  --max-db-connections N         PgBouncer max_db_connections (default 100)
  --max-user-connections N       PgBouncer max_user_connections (default 100)
  --max-client-conn N            PgBouncer max_client_conn (default 1000)

Environment variables with the same names as the compose settings are honored:
POSTGRES_MAX_CONNECTIONS, PGBOUNCER_INSTANCES, PGBOUNCER_DEFAULT_POOL_SIZE,
PGBOUNCER_RESERVE_POOL_SIZE, PGBOUNCER_MAX_DB_CONNECTIONS,
PGBOUNCER_MAX_USER_CONNECTIONS, PGBOUNCER_MAX_CLIENT_CONN.
GATEWAY_REPLICAS, MSGWORKER_REPLICAS, AGENT_WORKER_REPLICAS,
BOT_WORKER_REPLICAS, DB_BUDGET_PROFILE and DB_BUDGET_CONFIG_DIR also work.

Formulas:
  app pool total = gateways * max_open(gateway YAML)
                 + msgworkers * max_open(msgworker YAML)
                 + agent workers * max_open(agent-worker YAML)
                 + bot workers * max_open(bot-worker YAML)

  safety line    = max_connections * safety_percent / 100

  PgBouncer default_pool_size is per (database, user) pair, not global:
    burst ceiling per pair = default_pool_size + reserve_pool_size
    per-pooler ceiling     = min(burst ceiling,
                                 max_db_connections,
                                 max_user_connections)
    server connections     = pgbouncer instances * per-pooler ceiling
                             + direct migration/admin/monitoring connections

max_db_connections caps one database across users; max_user_connections caps
one user across databases. max_client_conn limits client sockets on one pooler,
not server connections. A value of 0 disables the corresponding PgBouncer cap.

Examples:
  make db-budget
  ./scripts/db-budget.sh --msgworker 8 --agent-worker 2 --bot-worker 2
  ./scripts/db-budget.sh --profile docker --gateway 2 --msgworker 3
  PGBOUNCER_INSTANCES=2 ./scripts/db-budget.sh --msgworker 16
EOF
}

validate_uint() {
	local name=$1 value=$2
	[[ "$value" =~ ^[0-9]+$ ]] || die "$name must be a non-negative integer (got '$value')"
	printf '%d\n' "$((10#$value))"
}

validate_positive() {
	local name=$1 value=$2
	[[ "$value" =~ ^[0-9]+$ ]] || die "$name must be a positive integer (got '$value')"
	value=$((10#$value))
	((value > 0)) || die "$name must be greater than zero"
	printf '%d\n' "$value"
}

set_profile() {
	case "$1" in
	scale | docker)
		PROFILE=$1
		;;
	*)
		die "unknown profile '$1' (want scale or docker)"
		;;
	esac
}

GATEWAY_CONFIG_OVERRIDE=
MSGWORKER_CONFIG_OVERRIDE=

parse_max_open() {
	local path=$1
	[[ -f "$path" ]] || die "config file not found: $path"

	local value
	value=$(
		awk '
			/^[[:space:]]*#/ { next }
			/^[[:space:]]*max_open_conns[[:space:]]*:/ {
				line = $0
				sub(/#.*/, "", line)
				sub(/^[^:]*:[[:space:]]*/, "", line)
				gsub(/[[:space:]]/, "", line)
				print line
				exit
			}
		' "$path" | tr -d "\"'"
	)

	[[ -n "$value" ]] || die "max_open_conns not found in $path"
	[[ "$value" =~ ^[0-9]+$ ]] || die "invalid max_open_conns '$value' in $path"
	printf '%d\n' "$((10#$value))"
}

display_path() {
	local path=$1
	if [[ "$path" == "$ROOT_DIR/"* ]]; then
		printf '%s\n' "${path#"$ROOT_DIR"/}"
	else
		printf '%s\n' "$path"
	fi
}

set_profile "$PROFILE"

while (($# > 0)); do
	case "$1" in
	--gateway)
		(($# >= 2)) || die "missing value for --gateway"
		GATEWAY_REPLICAS=$(validate_uint --gateway "$2") || exit 2
		shift 2
		;;
	--msgworker)
		(($# >= 2)) || die "missing value for --msgworker"
		MSGWORKER_REPLICAS=$(validate_uint --msgworker "$2") || exit 2
		shift 2
		;;
	--agent-worker)
		(($# >= 2)) || die "missing value for --agent-worker"
		AGENT_WORKER_REPLICAS=$(validate_uint --agent-worker "$2") || exit 2
		shift 2
		;;
	--bot-worker)
		(($# >= 2)) || die "missing value for --bot-worker"
		BOT_WORKER_REPLICAS=$(validate_uint --bot-worker "$2") || exit 2
		shift 2
		;;
	--postgres-max-connections | --max-connections)
		(($# >= 2)) || die "missing value for $1"
		POSTGRES_MAX_CONNECTIONS=$(validate_positive "$1" "$2") || exit 2
		shift 2
		;;
	--safety-percent)
		(($# >= 2)) || die "missing value for --safety-percent"
		SAFETY_PERCENT=$(validate_positive --safety-percent "$2") || exit 2
		((SAFETY_PERCENT <= 100)) || die "--safety-percent must be between 1 and 100"
		shift 2
		;;
	--profile)
		(($# >= 2)) || die "missing value for --profile"
		set_profile "$2"
		shift 2
		;;
	--gateway-config)
		(($# >= 2)) || die "missing value for --gateway-config"
		GATEWAY_CONFIG_OVERRIDE=$2
		shift 2
		;;
	--msgworker-config)
		(($# >= 2)) || die "missing value for --msgworker-config"
		MSGWORKER_CONFIG_OVERRIDE=$2
		shift 2
		;;
	--config-dir)
		(($# >= 2)) || die "missing value for --config-dir"
		CONFIG_DIR=$2
		shift 2
		;;
	--pgbouncer-instances | --poolers)
		(($# >= 2)) || die "missing value for $1"
		PGBOUNCER_INSTANCES=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	--default-pool-size)
		(($# >= 2)) || die "missing value for --default-pool-size"
		PGBOUNCER_DEFAULT_POOL_SIZE=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	--reserve-pool-size)
		(($# >= 2)) || die "missing value for --reserve-pool-size"
		PGBOUNCER_RESERVE_POOL_SIZE=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	--max-db-connections)
		(($# >= 2)) || die "missing value for --max-db-connections"
		PGBOUNCER_MAX_DB_CONNECTIONS=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	--max-user-connections)
		(($# >= 2)) || die "missing value for --max-user-connections"
		PGBOUNCER_MAX_USER_CONNECTIONS=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	--max-client-conn)
		(($# >= 2)) || die "missing value for --max-client-conn"
		PGBOUNCER_MAX_CLIENT_CONN=$(validate_uint "$1" "$2") || exit 2
		shift 2
		;;
	-h | --help)
		usage
		exit 0
		;;
	--)
		shift
		break
		;;
	*)
		die "unknown argument '$1' (try --help)"
		;;
	esac
done

# Re-validate values that may have come from the environment rather than a
# flag. Leading zeroes are normalized with base-10 parsing.
GATEWAY_REPLICAS=$(validate_uint GATEWAY_REPLICAS "$GATEWAY_REPLICAS") || exit 2
MSGWORKER_REPLICAS=$(validate_uint MSGWORKER_REPLICAS "$MSGWORKER_REPLICAS") || exit 2
AGENT_WORKER_REPLICAS=$(validate_uint AGENT_WORKER_REPLICAS "$AGENT_WORKER_REPLICAS") || exit 2
BOT_WORKER_REPLICAS=$(validate_uint BOT_WORKER_REPLICAS "$BOT_WORKER_REPLICAS") || exit 2
POSTGRES_MAX_CONNECTIONS=$(validate_positive POSTGRES_MAX_CONNECTIONS "$POSTGRES_MAX_CONNECTIONS") || exit 2
SAFETY_PERCENT=$(validate_positive DB_BUDGET_SAFETY_PERCENT "$SAFETY_PERCENT") || exit 2
((SAFETY_PERCENT <= 100)) || die "DB_BUDGET_SAFETY_PERCENT must be between 1 and 100"
PGBOUNCER_INSTANCES=$(validate_uint PGBOUNCER_INSTANCES "$PGBOUNCER_INSTANCES") || exit 2
PGBOUNCER_DEFAULT_POOL_SIZE=$(validate_uint PGBOUNCER_DEFAULT_POOL_SIZE "$PGBOUNCER_DEFAULT_POOL_SIZE") || exit 2
PGBOUNCER_RESERVE_POOL_SIZE=$(validate_uint PGBOUNCER_RESERVE_POOL_SIZE "$PGBOUNCER_RESERVE_POOL_SIZE") || exit 2
PGBOUNCER_MAX_DB_CONNECTIONS=$(validate_uint PGBOUNCER_MAX_DB_CONNECTIONS "$PGBOUNCER_MAX_DB_CONNECTIONS") || exit 2
PGBOUNCER_MAX_USER_CONNECTIONS=$(validate_uint PGBOUNCER_MAX_USER_CONNECTIONS "$PGBOUNCER_MAX_USER_CONNECTIONS") || exit 2
PGBOUNCER_MAX_CLIENT_CONN=$(validate_uint PGBOUNCER_MAX_CLIENT_CONN "$PGBOUNCER_MAX_CLIENT_CONN") || exit 2

AGENT_WORKER_CONFIG="$CONFIG_DIR/agent-worker.yaml"
BOT_WORKER_CONFIG="$CONFIG_DIR/bot-worker.yaml"

case "$PROFILE" in
scale)
	GATEWAY_CONFIG="${GATEWAY_CONFIG_OVERRIDE:-$CONFIG_DIR/config.scale.yaml}"
	MSGWORKER_CONFIG="${MSGWORKER_CONFIG_OVERRIDE:-$CONFIG_DIR/config.scale.yaml}"
	;;
docker)
	GATEWAY_CONFIG="${GATEWAY_CONFIG_OVERRIDE:-$CONFIG_DIR/config.docker.yaml}"
	MSGWORKER_CONFIG="${MSGWORKER_CONFIG_OVERRIDE:-$CONFIG_DIR/config.docker.yaml}"
	;;
esac

GATEWAY_POOL=$(parse_max_open "$GATEWAY_CONFIG") || exit 2
MSGWORKER_POOL=$(parse_max_open "$MSGWORKER_CONFIG") || exit 2
AGENT_WORKER_POOL=$(parse_max_open "$AGENT_WORKER_CONFIG") || exit 2
BOT_WORKER_POOL=$(parse_max_open "$BOT_WORKER_CONFIG") || exit 2

GATEWAY_TOTAL=$((GATEWAY_REPLICAS * GATEWAY_POOL))
MSGWORKER_TOTAL=$((MSGWORKER_REPLICAS * MSGWORKER_POOL))
AGENT_WORKER_TOTAL=$((AGENT_WORKER_REPLICAS * AGENT_WORKER_POOL))
BOT_WORKER_TOTAL=$((BOT_WORKER_REPLICAS * BOT_WORKER_POOL))
TOTAL=$((GATEWAY_TOTAL + MSGWORKER_TOTAL + AGENT_WORKER_TOTAL + BOT_WORKER_TOTAL))

SAFETY_LINE=$((POSTGRES_MAX_CONNECTIONS * SAFETY_PERCENT / 100))
SAFETY_HEADROOM=$((SAFETY_LINE - TOTAL))
HARD_HEADROOM=$((POSTGRES_MAX_CONNECTIONS - TOTAL))

PGBOUNCER_CEILING=$((PGBOUNCER_DEFAULT_POOL_SIZE + PGBOUNCER_RESERVE_POOL_SIZE))
if ((PGBOUNCER_MAX_DB_CONNECTIONS > 0 && PGBOUNCER_CEILING > PGBOUNCER_MAX_DB_CONNECTIONS)); then
	PGBOUNCER_CEILING=$PGBOUNCER_MAX_DB_CONNECTIONS
fi
if ((PGBOUNCER_MAX_USER_CONNECTIONS > 0 && PGBOUNCER_CEILING > PGBOUNCER_MAX_USER_CONNECTIONS)); then
	PGBOUNCER_CEILING=$PGBOUNCER_MAX_USER_CONNECTIONS
fi
PGBOUNCER_SERVER_TOTAL=$((PGBOUNCER_INSTANCES * PGBOUNCER_CEILING))
PGBOUNCER_CLIENT_TOTAL=$((PGBOUNCER_INSTANCES * PGBOUNCER_MAX_CLIENT_CONN))
PGBOUNCER_HEADROOM=$((SAFETY_LINE - PGBOUNCER_SERVER_TOTAL))

printf 'PostgreSQL connection budget (profile: %s)\n' "$PROFILE"
printf 'max_connections=%d, safety line=%d%% = %d\n\n' "$POSTGRES_MAX_CONNECTIONS" "$SAFETY_PERCENT" "$SAFETY_LINE"
printf '%-14s %-34s %6s x %-4s = %s\n' 'SERVICE' 'CONFIG' 'POOL' 'REPL' 'CONNECTIONS'
printf '%-14s %-34s %6d x %-4d = %d\n' 'gateway' "$(display_path "$GATEWAY_CONFIG")" "$GATEWAY_POOL" "$GATEWAY_REPLICAS" "$GATEWAY_TOTAL"
printf '%-14s %-34s %6d x %-4d = %d\n' 'msgworker' "$(display_path "$MSGWORKER_CONFIG")" "$MSGWORKER_POOL" "$MSGWORKER_REPLICAS" "$MSGWORKER_TOTAL"
printf '%-14s %-34s %6d x %-4d = %d\n' 'agent-worker' "$(display_path "$AGENT_WORKER_CONFIG")" "$AGENT_WORKER_POOL" "$AGENT_WORKER_REPLICAS" "$AGENT_WORKER_TOTAL"
printf '%-14s %-34s %6d x %-4d = %d\n' 'bot-worker' "$(display_path "$BOT_WORKER_CONFIG")" "$BOT_WORKER_POOL" "$BOT_WORKER_REPLICAS" "$BOT_WORKER_TOTAL"
printf '%s\n' '--------------------------------------------------------------------------'
printf 'Total process pools: %d\n' "$TOTAL"
printf 'Safety line (%d%% of %d): %d\n' "$SAFETY_PERCENT" "$POSTGRES_MAX_CONNECTIONS" "$SAFETY_LINE"
if ((SAFETY_HEADROOM >= 0)); then
	printf 'Headroom to safety line: %d\n' "$SAFETY_HEADROOM"
else
	printf 'Over safety line by: %d\n' "$((0 - SAFETY_HEADROOM))"
fi
if ((HARD_HEADROOM >= 0)); then
	printf 'Headroom to hard limit (%d): %d\n' "$POSTGRES_MAX_CONNECTIONS" "$HARD_HEADROOM"
else
	printf 'Over hard limit (%d) by: %d\n' "$POSTGRES_MAX_CONNECTIONS" "$((0 - HARD_HEADROOM))"
fi

if ((TOTAL > POSTGRES_MAX_CONNECTIONS)); then
	printf 'Status: OVER HARD LIMIT - direct pools exceed max_connections; use PgBouncer or lower max_open_conns.\n'
elif ((TOTAL > SAFETY_LINE)); then
	printf 'Status: OVER BUDGET - direct pools exceed the %d%% safety line; use PgBouncer or lower max_open_conns.\n' "$SAFETY_PERCENT"
else
	printf 'Status: OK - total is at or below the %d%% safety line.\n' "$SAFETY_PERCENT"
fi

printf '\nPgBouncer server-pool math (per database/user pair):\n'
printf '  default_pool_size=%d + reserve_pool_size=%d = %d burst ceiling\n' \
	"$PGBOUNCER_DEFAULT_POOL_SIZE" "$PGBOUNCER_RESERVE_POOL_SIZE" "$PGBOUNCER_CEILING"
printf '  capped by max_db_connections=%d and max_user_connections=%d\n' \
	"$PGBOUNCER_MAX_DB_CONNECTIONS" "$PGBOUNCER_MAX_USER_CONNECTIONS"
printf '  %d pooler instance(s) x %d = %d real PostgreSQL server connections\n' \
	"$PGBOUNCER_INSTANCES" "$PGBOUNCER_CEILING" "$PGBOUNCER_SERVER_TOTAL"
printf '  app client pools: %d <= max_client_conn %d per pooler (%d total)\n' \
	"$TOTAL" "$PGBOUNCER_MAX_CLIENT_CONN" "$PGBOUNCER_CLIENT_TOTAL"
if ((PGBOUNCER_INSTANCES > 0 && TOTAL > PGBOUNCER_CLIENT_TOTAL)); then
	printf '  WARNING: app client pools exceed aggregate max_client_conn; add poolers or lower app pools.\n'
fi
if ((PGBOUNCER_HEADROOM >= 0)); then
	printf '  headroom for migrations/admin/monitoring under the safety line: %d\n' "$PGBOUNCER_HEADROOM"
else
	printf '  WARNING: pooler server ceiling alone exceeds the safety line by %d\n' "$((0 - PGBOUNCER_HEADROOM))"
fi
printf '  default_pool_size applies per pair; add pairs for extra databases or users.\n'

if ((TOTAL > SAFETY_LINE)); then
	exit 1
fi
exit 0
