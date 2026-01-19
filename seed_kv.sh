#!/bin/sh
set -e

CONSUL="http://consul:8500"
PREFIX="${CONSUL_KV_PREFIX:-lab5}"

echo "[seed] waiting consul..."
until curl -sS "$CONSUL/v1/status/leader" | grep -q ":"; do
  sleep 1
done

echo "[seed] put KV prefix=$PREFIX"

curl -sS -X PUT --data "lab-cluster" \
  "$CONSUL/v1/kv/$PREFIX/hazelcast/cluster_name" >/dev/null

curl -sS -X PUT --data "hz-1:5701,hz-2:5701,hz-3:5701" \
  "$CONSUL/v1/kv/$PREFIX/hazelcast/members" >/dev/null

curl -sS -X PUT --data "messages" \
  "$CONSUL/v1/kv/$PREFIX/hazelcast/map_name" >/dev/null

curl -sS -X PUT --data "mq" \
  "$CONSUL/v1/kv/$PREFIX/hazelcast/queue_name" >/dev/null

echo "[seed] done"
