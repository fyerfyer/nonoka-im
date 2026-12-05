#!/usr/bin/env bash
#
# k8s-plan.sh — sanity-check a nonoka-im Kubernetes topology and print a
# ready-to-run Helm command. This is a planning aid, not a scheduler: it
# catches the common mistakes (PDB larger than the replica count, HPA max below
# min, DoNotSchedule with fewer than two domains, etc.).
#
# Environment:
#   PROFILE=full|im|im-bot     components to enable          (full)
#   NODES=3                    app-eligible Kubernetes nodes (3)
#   GATEWAYS=2                 gateway replicas              (2)
#   MSGWORKERS=3               msgworker replicas            (3)
#   AGENTS=2                   agent-worker replicas         (2; 0 for im profiles)
#   BOTS=2                     bot-worker replicas           (2; 0 for im-only)
#   TOPOLOGY=DoNotSchedule     hostname spread policy        (DoNotSchedule)
#   PDB=1                      maxUnavailable for PDBs       (1; 0 disables)
#   HPA=0                      print HPA sizing hints         (0)
#   JSON=0                     emit JSON instead of text     (0)
#
# Usage:
#   ./scripts/k8s-plan.sh
#   NODES=4 GATEWAYS=3 MSGWORKERS=4 ./scripts/k8s-plan.sh
#   JSON=1 ./scripts/k8s-plan.sh
#
set -euo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
PROFILE="${PROFILE:-full}"
NODES="${NODES:-3}"
GATEWAYS="${GATEWAYS:-2}"
MSGWORKERS="${MSGWORKERS:-3}"
AGENTS="${AGENTS:-2}"
BOTS="${BOTS:-2}"
TOPOLOGY="${TOPOLOGY:-DoNotSchedule}"
PDB="${PDB:-1}"
HPA="${HPA:-0}"
JSON="${JSON:-0}"

info() { echo "==> $*" >&2; }
fail() { echo "ERROR: $*" >&2; exit 1; }

is_int() { [[ "${1:-}" =~ ^[0-9]+$ ]]; }

validate() {
  is_int "$NODES" || fail "NODES must be a non-negative integer"
  is_int "$GATEWAYS" || fail "GATEWAYS must be a non-negative integer"
  is_int "$MSGWORKERS" || fail "MSGWORKERS must be a non-negative integer"
  is_int "$AGENTS" || fail "AGENTS must be a non-negative integer"
  is_int "$BOTS" || fail "BOTS must be a non-negative integer"
  is_int "$PDB" || fail "PDB must be 0 or a positive integer"
  is_int "$HPA" || fail "HPA must be 0 or 1"
  case "$PROFILE" in
    full|im|im-bot) ;;
    *) fail "PROFILE must be full, im or im-bot" ;;
  esac
  case "$TOPOLOGY" in
    DoNotSchedule|ScheduleAnyway) ;;
    *) fail "TOPOLOGY must be DoNotSchedule or ScheduleAnyway" ;;
  esac

  (( NODES >= 1 )) || fail "NODES must be at least 1"
  (( GATEWAYS >= 1 )) || fail "at least one gateway is required"
  (( MSGWORKERS >= 1 )) || fail "at least one msgworker is required"

  if [[ "$PROFILE" == "im" ]]; then
    (( AGENTS == 0 )) || fail "PROFILE=im requires AGENTS=0"
    (( BOTS == 0 )) || fail "PROFILE=im requires BOTS=0"
  elif [[ "$PROFILE" == "im-bot" ]]; then
    (( AGENTS == 0 )) || fail "PROFILE=im-bot requires AGENTS=0"
    (( BOTS >= 1 )) || fail "PROFILE=im-bot requires BOTS >= 1"
  fi

  if (( PDB > 0 )); then
    (( GATEWAYS > PDB )) || fail "GATEWAYS ($GATEWAYS) must be greater than PDB maxUnavailable ($PDB)"
    (( MSGWORKERS > PDB )) || fail "MSGWORKERS ($MSGWORKERS) must be greater than PDB maxUnavailable ($PDB)"
    if (( AGENTS > 0 )); then (( AGENTS > PDB )) || fail "AGENTS ($AGENTS) must be greater than PDB maxUnavailable ($PDB)"; fi
    if (( BOTS > 0 )); then (( BOTS > PDB )) || fail "BOTS ($BOTS) must be greater than PDB maxUnavailable ($PDB)"; fi
  fi

  if [[ "$TOPOLOGY" == "DoNotSchedule" ]]; then
    (( NODES >= 2 )) || fail "DoNotSchedule hostname spread with minDomains=2 needs at least 2 app-eligible nodes"
  fi

  if (( HPA == 1 )); then
    (( GATEWAYS >= 2 )) || fail "HPA gateway minReplicas should be >= 2 for HA"
    (( MSGWORKERS >= 3 )) || fail "HPA msgworker minReplicas should be >= 3 for HA"
  fi
}

component_args() {
  local -a args=()
  args+=("--set=gateway.enabled=true")
  args+=("--set=msgworker.enabled=true")
  args+=("--set=gateway.replicas=$GATEWAYS")
  args+=("--set=msgworker.replicas=$MSGWORKERS")

  if [[ "$PROFILE" == "im" ]]; then
    args+=("--set=agentWorker.enabled=false" "--set=botWorker.enabled=false")
  elif [[ "$PROFILE" == "im-bot" ]]; then
    args+=("--set=agentWorker.enabled=false" "--set=botWorker.enabled=true" "--set=botWorker.replicas=$BOTS")
  else
    args+=("--set=agentWorker.enabled=true" "--set=botWorker.enabled=true")
    args+=("--set=agentWorker.replicas=$AGENTS" "--set=botWorker.replicas=$BOTS")
  fi

  if (( PDB > 0 )); then
    args+=("--set=gateway.pdb.enabled=true" "--set=gateway.pdb.maxUnavailable=$PDB")
    args+=("--set=msgworker.pdb.enabled=true" "--set=msgworker.pdb.maxUnavailable=$PDB")
    if (( AGENTS > 0 )); then args+=("--set=agentWorker.pdb.enabled=true" "--set=agentWorker.pdb.maxUnavailable=$PDB"); fi
    if (( BOTS > 0 )); then args+=("--set=botWorker.pdb.enabled=true" "--set=botWorker.pdb.maxUnavailable=$PDB"); fi
  fi

  if (( HPA == 1 )); then
    args+=("--set=gateway.hpa.enabled=true" "--set=gateway.hpa.minReplicas=$GATEWAYS")
    args+=("--set=msgworker.hpa.enabled=true" "--set=msgworker.hpa.minReplicas=$MSGWORKERS")
  fi

  printf '%s\n' "${args[@]}"
}

main() {
  validate

  local -a helm_args=()
  while IFS= read -r line; do helm_args+=("$line"); done < <(component_args)

  local total_pods=$((GATEWAYS + MSGWORKERS + AGENTS + BOTS))
  local profile_values="values-ha.yaml"
  [[ "$PROFILE" == "im" ]] && profile_values="values-im.yaml"
  [[ "$PROFILE" == "im-bot" ]] && profile_values="values-im-bot.yaml"

  if [[ "$JSON" == "1" ]]; then
    python3 - "$PROFILE" "$NODES" "$GATEWAYS" "$MSGWORKERS" "$AGENTS" "$BOTS" "$TOPOLOGY" "$PDB" "$HPA" "$total_pods" <<'PY'
import json, sys
keys = ["profile","nodes","gateways","msgworkers","agents","bots","topology","pdb_max_unavailable","hpa","total_app_pods"]
vals = sys.argv[1:]
out = {}
for k, v in zip(keys, vals):
    if k in ("hpa","pdb_max_unavailable","nodes","gateways","msgworkers","agents","bots","total_app_pods"):
        out[k] = int(v)
    else:
        out[k] = v
print(json.dumps(out, indent=2))
PY
    return 0
  fi

  cat <<EOF
nonoka-im Kubernetes topology plan
  profile:          $PROFILE
  app nodes:        $NODES
  gateway:          $GATEWAYS
  msgworker:        $MSGWORKERS
  agent-worker:     $AGENTS
  bot-worker:       $BOTS
  total app pods:   $total_pods
  topology spread:  $TOPOLOGY (hostname, maxSkew 1)
  PDB maxUnavailable: $PDB
  HPA hints:        $([[ "$HPA" == "1" ]] && echo enabled || echo disabled)

Recommendations:
  - keep at least $((NODES - 1)) app nodes healthy; PDB protects voluntary evictions, not node loss.
  - with $TOPOLOGY, minDomains=2 requires at least 2 app-eligible nodes.
  - HPA scale-down should be slower than scale-up; use KEDA for Kafka lag / queue depth.
  - the chart does not install PostgreSQL/Redis/MongoDB/Kafka/OpenFGA; use managed services or operators.
EOF

  echo
  echo "Helm command (review the Secret/OpenFGA values before running):"
  printf 'helm upgrade --install nonoka %s \\\n' "deploy/helm/nonoka-im"
  printf '  --namespace nonoka --create-namespace \\\n'
  printf '  -f %s \\\n' "deploy/helm/nonoka-im/$profile_values"
  local arg
  for arg in "${helm_args[@]}"; do
    printf '  %q \\\n' "$arg"
  done
  printf '  --wait --timeout 15m\n'
}

main "$@"
