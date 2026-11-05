#!/usr/bin/env bash
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
#
# One experiment end to end: check data -> start cluster -> load -> flush + ANALYZE -> run -> stop.
#
#   run_all.sh exp1|exp4 --data-dir DIR --work DIR [--host ADDR] [--runs N] [--drop-caches] [-- start.sh args]
#
# exp1 uses the 1-NC layout and writes recall.md; exp4 uses the 2-NC layout and writes
# exp4_summary.csv. Results go to results/<exp>-<timestamp>/ next to this script. Arguments after
# `--` go to cluster/start.sh (e.g. --heap 40g, --nc2-host ADDR, --asterix-home DIR).
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
EXP=${1:?usage: run_all.sh exp1|exp4 --data-dir DIR --work DIR ...}; shift
DATA= WORK= HOST=127.0.0.1 RUNS=11 DROP= START_ARGS=()
while [ $# -gt 0 ]; do
  case $1 in
    --data-dir) DATA=$2; shift 2 ;;
    --work) WORK=$2; shift 2 ;;
    --host) HOST=$2; shift 2 ;;
    --runs) RUNS=$2; shift 2 ;;
    --drop-caches) DROP=--drop-caches; shift ;;
    --) shift; START_ARGS=("$@"); break ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
[ -n "$DATA" ] && [ -n "$WORK" ] || { echo "--data-dir and --work are required" >&2; exit 2; }
case $EXP in exp1) NODES=1 ;; exp4) NODES=2 ;; *) echo "experiment must be exp1 or exp4" >&2; exit 2 ;; esac

OUT=$HERE/results/$EXP-$(date +%Y%m%d-%H%M%S)
mkdir -p "$OUT"
log() { echo "$(date +%T) $*" | tee -a "$OUT/status.log"; }
PY=${PYTHON:-python3}

log "checking datasets in $DATA"
$PY "$HERE/datasets/check_datasets.py" --no-sha "$DATA" | tee -a "$OUT/status.log"

"$HERE/cluster/start.sh" --work "$WORK" --nodes $NODES --host "$HOST" ${START_ARGS[@]+"${START_ARGS[@]}"} | tee -a "$OUT/status.log"
trap '"$HERE/cluster/stop.sh" --work "$WORK" --host "$HOST" | tee -a "$OUT/status.log"' EXIT

log "loading (row + column copies of 6 datasets)"
$PY "$HERE/scripts/load.py" --host "$HOST" --data-dir "$DATA" > "$OUT/load.log" 2>&1
log "$(tail -1 "$OUT/load.log")"

if [ "$EXP" = exp1 ]; then
  log "Exp. 1: infer + validate every record"
  $PY "$HERE/scripts/exp1_recall.py" --host "$HOST" --data-dir "$DATA" --out "$OUT" --prep > "$OUT/exp1.log" 2>&1
  log "$(tail -1 "$OUT/exp1.log")"
  cat "$OUT/recall.md"
else
  log "Exp. 4: flush + ANALYZE, then $RUNS runs per call"
  $PY "$HERE/scripts/exp4_timing.py" --host "$HOST" --out "$OUT" --runs "$RUNS" --prep $DROP > "$OUT/exp4.log" 2>&1
  log "$(tail -1 "$OUT/exp4.log")"
  cat "$OUT/exp4_summary.csv"
fi
log "results in $OUT"
