#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Usage: deploy_v6.sh ROLE [ARGS]
  replay|export (.53)     Java entry point arguments
  jm (.55), tm (.54/.56/.62)   Dedicated FLINK_HOME and FLINK_CONF_DIR
  submit (.55)            ClusterNavigationJob arguments
  kafka (.57)             KAFKA_HOME and KAFKA_CONFIG for a prepared v6 broker
  topics (.57)            Create the six v6 topics
  nfs (.60)               Verify the existing v6 export, given its absolute path
  rknn (.76-.78)          Start the supplied RKNN service command
  gpu (.189, lst)         GPU_UUID, then model command with explicit loopback bind
GPU command must accept --host 127.0.0.1 --port 18190.
Set V6_ARTIFACTS to the staged target directory on .53 and .55 if needed.
EOF
}

fail() { printf '%s\n' "$*" >&2; exit 1; }
role=${1:-}
case "$role" in
  ''|-h|--help) usage; exit 0 ;;
  replay|export) nodes=53 ;;
  jm|submit) nodes=55 ;;
  tm) nodes='54 56 62' ;;
  kafka|topics) nodes=57 ;;
  nfs) nodes=60 ;;
  rknn) nodes='76 77 78' ;;
  gpu) nodes=189 ;;
  *) usage >&2; exit 2 ;;
esac
shift
ips=" $(hostname -I) "
[[ "$ips" != *' 192.168.225.69 '* && "$ips" != *' 192.168.225.61 '* && "$ips" != *' 192.168.225.64 '* ]] || fail 'Protected node'
allowed=false
for node in $nodes; do
  if [[ "$ips" == *" 192.168.10.$node "* ]]; then allowed=true; break; fi
done
$allowed || fail "Wrong host for $role"
artifacts=${V6_ARTIFACTS:-$(cd -- "$(dirname -- "$0")" && pwd)/target}
bootstrap=192.168.225.57:9092
case "$role" in
  replay|export)
    entry=KafkaReplayProducer
    [[ "$role" != export ]] || entry=KafkaSinkExporter
    exec java -cp "$artifacts/replay-libs/*" "cn.ship716.nav.cluster.$entry" "$@" ;;
  jm|tm|submit)
    : "${FLINK_HOME:?Set dedicated v6 FLINK_HOME}" "${FLINK_CONF_DIR:?Set dedicated v6 FLINK_CONF_DIR}"
    export FLINK_CONF_DIR
    case "$role" in
      jm) exec "$FLINK_HOME/bin/jobmanager.sh" start 192.168.225.55 ;;
      tm) exec "$FLINK_HOME/bin/taskmanager.sh" start ;;
      submit) exec "$FLINK_HOME/bin/flink" run -d -m 192.168.225.55:8081 "$artifacts/cluster-deploy-1.0-SNAPSHOT-shaded.jar" "$@" ;;
    esac ;;
  kafka)
    : "${KAFKA_HOME:?Set KAFKA_HOME}" "${KAFKA_CONFIG:?Set prepared v6 KRaft configuration}"
    exec "$KAFKA_HOME/bin/kafka-server-start.sh" "$KAFKA_CONFIG" ;;
  topics)
    : "${KAFKA_HOME:?Set KAFKA_HOME}"
    for topic in nav.image.v1 nav.radar.v1 nav.revision.v1 sink.fast.v1 sink.slow.v1 fa04.action-state.v1; do
      "$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server "$bootstrap" --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
    done ;;
  nfs)
    [[ $# == 1 && $1 == /* ]] || fail 'Supply the absolute v6 export path'
    exportfs -s | awk -v path="$1" '$1 == path {print; found=1} END {exit !found}' ;;
  rknn)
    [[ $# -gt 0 ]] || fail 'Supply the RKNN service command'
    exec "$@" ;;
  gpu)
    [[ $(id -un) == lst && $# -gt 0 ]] || fail 'Run as lst with the model service command'
    : "${GPU_UUID:?Set the UUID of an available GPU}"
    [[ "$GPU_UUID" =~ ^GPU-[a-fA-F0-9-]+$ ]] || fail 'Invalid physical GPU UUID'
    read -r index free_mib < <(nvidia-smi --id="$GPU_UUID" --query-gpu=index,memory.free --format=csv,noheader,nounits | tr -d ',')
    [[ "$index" =~ ^[0-9]+$ && "$index" != [234] && "$free_mib" =~ ^[0-9]+$ && "$free_mib" -ge 10240 ]] || fail 'GPU is protected or has less than 10 GiB free'
    export CUDA_VISIBLE_DEVICES="$GPU_UUID"
    exec "$@" --host 127.0.0.1 --port 18190 ;;
esac
