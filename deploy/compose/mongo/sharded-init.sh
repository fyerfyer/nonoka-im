#!/usr/bin/env bash
# Initialise the development MongoDB sharded cluster used by
# deploy/compose/mongo-sharded.yml.
#
# Topology (all single-member replica sets, NOT production HA):
#   cfgrs    : cfg1
#   shard1rs : shard1
#   shard2rs : shard2
#   mongos   : router published on the host
#
# Collections are sharded after the replica sets are available. The
# application creates indexes that include the shard keys, so the unique-index
# constraint is satisfied for messages/inboxes/mention_inboxes/topic_seqs.
set -euo pipefail

wait_for_ping() {
  local host="$1"
  local attempts="${2:-60}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    if mongosh --host "${host}" --quiet --eval 'db.adminCommand({ping:1}).ok' 2>/dev/null | grep -q 1; then
      return 0
    fi
    sleep 2
  done
  echo "mongo-sharded-init: timed out waiting for ${host}" >&2
  return 1
}

wait_for_primary() {
  local host="$1"
  local attempts="${2:-90}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    if mongosh --host "${host}" --quiet --eval 'db.hello().isWritablePrimary' 2>/dev/null | grep -q true; then
      return 0
    fi
    sleep 2
  done
  echo "mongo-sharded-init: ${host} did not become primary" >&2
  return 1
}

init_config_rs() {
  wait_for_ping cfg1
  mongosh --host cfg1 --quiet --eval '
    try {
      rs.status();
    } catch (e) {
      rs.initiate({
        _id: "cfgrs",
        configsvr: true,
        members: [{_id: 0, host: "cfg1:27017"}]
      });
    }
  '
  wait_for_primary cfg1
}

init_shard_rs() {
  local host="$1"
  local rs="$2"
  wait_for_ping "${host}"
  mongosh --host "${host}" --quiet --eval "
    try {
      rs.status();
    } catch (e) {
      rs.initiate({
        _id: '${rs}',
        members: [{_id: 0, host: '${host}:27017'}]
      });
    }
  "
  wait_for_primary "${host}"
}

echo "mongo-sharded-init: initiating config server replica set"
init_config_rs

echo "mongo-sharded-init: initiating shard replica sets"
init_shard_rs shard1 shard1rs
init_shard_rs shard2 shard2rs

# mongos crash-loops until the config server has a primary; wait for it now.
echo "mongo-sharded-init: waiting for mongos"
wait_for_ping mongos 90

mongosh --host mongos --quiet --eval '
  const existing = db.getSiblingDB("config").shards.find().toArray().map(s => s._id);
  if (!existing.includes("shard1rs")) {
    sh.addShard("shard1rs/shard1:27017");
  }
  if (!existing.includes("shard2rs")) {
    sh.addShard("shard2rs/shard2:27017");
  }
  sh.enableSharding("nonoka_im");

  const dbName = "nonoka_im";
  const ns = (name) => db.getSiblingDB(dbName).getCollection(name);
  for (const name of ["messages", "inboxes", "mention_inboxes", "topic_seqs", "delivery_status"]) {
    try { db.getSiblingDB(dbName).createCollection(name); } catch (e) { /* NamespaceExists */ }
  }
  sh.shardCollection(dbName + ".messages", {topic: "hashed"});
  sh.shardCollection(dbName + ".inboxes", {user_id: "hashed"});
  sh.shardCollection(dbName + ".mention_inboxes", {user_id: "hashed"});
  sh.shardCollection(dbName + ".topic_seqs", {topic: "hashed"});
  sh.shardCollection(dbName + ".delivery_status", {user_id: "hashed"});
  printjson(sh.status().shards);
'

echo "mongo-sharded-init: cluster ready (collections sharded)"
