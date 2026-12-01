#!/usr/bin/env bash
# Upload the delivery of one cut-off date (data file + control file) to HDFS
# and verify that what landed in HDFS matches the local files.
#
# Usage:   scripts/hdfs_landing.sh 2026-11-30
# Needs:   the HDFS containers running (see hdfs/docker-compose.yaml)
# Exit:    0 if the transfer is verified, 1 otherwise

set -euo pipefail

DATE="${1:?usage: scripts/hdfs_landing.sh YYYY-MM-DD}"
STAMP="${DATE//-/}"
DOCKER="${DOCKER:-sudo docker}"
HDFS="$DOCKER compose -f hdfs/docker-compose.yaml exec -T namenode hdfs"

LOCAL_DIR="data/raw"
CONTAINER_DIR="/project-data/raw"   # same folder, as seen inside the container
HDFS_DIR="/landing/loans/${STAMP}"

log() { echo "$(date '+%Y-%m-%d %H:%M:%S') | $*"; }

status=0
log "START hdfs_landing date=${DATE} target=${HDFS_DIR}"
$HDFS dfs -mkdir -p "$HDFS_DIR"

for name in "loans_${STAMP}.csv" "loans_${STAMP}.ctl"; do
    if [[ ! -f "${LOCAL_DIR}/${name}" ]]; then
        log "ERROR ${name} not found in ${LOCAL_DIR}"
        status=1
        continue
    fi

    # -f overwrites, so running the script twice is safe (idempotent)
    $HDFS dfs -put -f "${CONTAINER_DIR}/${name}" "${HDFS_DIR}/${name}"

    local_bytes=$(stat -c %s "${LOCAL_DIR}/${name}")
    hdfs_bytes=$($HDFS dfs -stat %b "${HDFS_DIR}/${name}" | tr -d '\r')

    if [[ "$local_bytes" == "$hdfs_bytes" ]]; then
        log "OK    ${name} local=${local_bytes} bytes hdfs=${hdfs_bytes} bytes"
    else
        log "ERROR ${name} size mismatch: local=${local_bytes} hdfs=${hdfs_bytes}"
        status=1
    fi
done

$HDFS dfs -ls "$HDFS_DIR"
if [[ $status -eq 0 ]]; then log "FINISH status=OK"; else log "FINISH status=NOTOK"; fi
exit $status
