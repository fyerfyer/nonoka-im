#!/usr/bin/env bash
# Create the Nonoka IM Kafka topics before any application starts.
#
# The scale compose stack disables broker-side auto-creation on purpose:
# silently inheriting broker defaults is how production clusters end up with
# 1-partition topics or DLQs with the wrong replication factor.
#
# Partition counts are per topic class:
#   * IM topics (default: im-messages and its DLQ/parked topics) use
#     KAFKA_IM_PARTITIONS, falling back to KAFKA_NUM_PARTITIONS for existing
#     deployments, then 12.
#   * agent-events and every topic whose name starts with agent-events (its
#     DLQ and parked topic) use KAFKA_AGENT_EVENT_PARTITIONS, default 64.
#
# Idempotent:
#   * missing topics are created with the requested partitions/replication;
#   * existing topics only ever have their partition count increased;
#   * min.insync.replicas is (re)applied to every topic.
#
# Replication factor changes on an existing topic require a partition
# reassignment and are reported, not attempted, here.
set -euo pipefail

bootstrap="${KAFKA_BOOTSTRAP:-kafka:19092}"
topics="${KAFKA_TOPICS:-im-messages im-messages-dlq im-messages-dlq-parked agent-events agent-events-dlq agent-events-dlq-parked}"
im_partitions="${KAFKA_IM_PARTITIONS:-${KAFKA_NUM_PARTITIONS:-12}}"
agent_event_partitions="${KAFKA_AGENT_EVENT_PARTITIONS:-64}"
replication="${KAFKA_REPLICATION_FACTOR:-1}"
min_isr="${KAFKA_MIN_INSYNC_REPLICAS:-}"

if [[ -z "${min_isr}" ]]; then
  if (( replication >= 2 )); then
    min_isr=2
  else
    min_isr=1
  fi
fi

if ! [[ "${im_partitions}" =~ ^[0-9]+$ ]] || (( im_partitions < 1 )); then
  echo "KAFKA_IM_PARTITIONS (or KAFKA_NUM_PARTITIONS fallback) must be a positive integer, got '${im_partitions}'" >&2
  exit 1
fi
if ! [[ "${agent_event_partitions}" =~ ^[0-9]+$ ]] || (( agent_event_partitions < 1 )); then
  echo "KAFKA_AGENT_EVENT_PARTITIONS must be a positive integer, got '${agent_event_partitions}'" >&2
  exit 1
fi
if ! [[ "${replication}" =~ ^[0-9]+$ ]] || (( replication < 1 )); then
  echo "KAFKA_REPLICATION_FACTOR must be a positive integer, got '${replication}'" >&2
  exit 1
fi
if ! [[ "${min_isr}" =~ ^[0-9]+$ ]] || (( min_isr < 1 )); then
  echo "KAFKA_MIN_INSYNC_REPLICAS must be a positive integer, got '${min_isr}'" >&2
  exit 1
fi
if (( min_isr > replication )); then
  echo "KAFKA_MIN_INSYNC_REPLICAS (${min_isr}) cannot exceed KAFKA_REPLICATION_FACTOR (${replication})" >&2
  exit 1
fi

# partition_count_for echoes the desired partition count for a topic. Agent
# events control-plane traffic scales independently from IM message traffic,
# and its DLQ/parked topics follow the source by sharing the prefix.
partition_count_for() {
  case "$1" in
    agent-events|agent-events-*)
      printf '%s\n' "${agent_event_partitions}"
      ;;
    *)
      printf '%s\n' "${im_partitions}"
      ;;
  esac
}

describe_field() {
  # $1 = topic, $2 = "PartitionCount:" or "ReplicationFactor:"
  kafka-topics --bootstrap-server "${bootstrap}" --describe --topic "$1" 2>/dev/null |
    awk -v field="$2" '{ for (i = 1; i < NF; i++) if ($i == field) { print $(i + 1); exit } }'
}

echo "kafka-init: bootstrap=${bootstrap} im.partitions=${im_partitions} agent-events.partitions=${agent_event_partitions} replication=${replication} min.insync.replicas=${min_isr}"
for topic in ${topics}; do
  partitions="$(partition_count_for "${topic}")"

  kafka-topics --bootstrap-server "${bootstrap}" \
    --create --if-not-exists \
    --topic "${topic}" \
    --partitions "${partitions}" \
    --replication-factor "${replication}" \
    --config "min.insync.replicas=${min_isr}"

  current_partitions="$(describe_field "${topic}" "PartitionCount:")"
  current_replication="$(describe_field "${topic}" "ReplicationFactor:")"
  if [[ -z "${current_partitions}" ]]; then
    echo "kafka-init: could not read metadata for ${topic}" >&2
    exit 1
  fi

  if (( current_partitions < partitions )); then
    echo "kafka-init: growing ${topic} partitions ${current_partitions} -> ${partitions}"
    kafka-topics --bootstrap-server "${bootstrap}" --alter --topic "${topic}" --partitions "${partitions}"
  elif (( current_partitions > partitions )); then
    # Never shrink: it drops data and Kafka does not support it. A topic may
    # legitimately be larger than the requested default after a manual scale-up.
    echo "kafka-init: keeping ${topic} at ${current_partitions} partitions (requested ${partitions})"
  fi

  if (( current_replication < replication )); then
    echo "kafka-init: WARNING ${topic} has replication factor ${current_replication}, requested ${replication}; run a partition reassignment to fix" >&2
  fi

  # Apply the durability setting even when the topic already existed.
  # kafka-topics --alter no longer accepts --config in Kafka 3.x; the
  # kafka-configs CLI is the supported path for topic config overrides.
  kafka-configs --bootstrap-server "${bootstrap}" \
    --entity-type topics --entity-name "${topic}" \
    --alter --add-config "min.insync.replicas=${min_isr}" >/dev/null
  final_partitions="${current_partitions}"
  if (( partitions > final_partitions )); then final_partitions="${partitions}"; fi
  echo "kafka-init: ${topic} ready (partitions=${final_partitions} replication=${current_replication} min.insync.replicas=${min_isr})"
done

echo "kafka-init: all topics ready"
