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
# Start a CC and its NC service(s) from a binary assembly built from this branch.
#
#   start.sh --work DIR [--nodes 1|2] [--host ADDR] [--nc2-host ADDR] [--heap SIZE] [--asterix-home DIR]
#
#   --work          data, logs, generated cc.conf and PID file (created if missing)
#   --nodes         1 = Exp. 1 layout (1 NC, 1 partition); 2 = Exp. 4 layout (2 NCs x 8 partitions)
#   --host          address of this machine (CC and NC 1); default 127.0.0.1
#   --nc2-host      address of NC 2; default --host, which runs both NCs here (second NC service
#                   on port 9091). For another machine, start bin/asterixncservice there first.
#   --heap          NC JVM heap; default 20g for --nodes 1, 3g for --nodes 2 (the paper's Exp. 4)
#   --asterix-home  unpacked assembly; default: the one `mvn install` builds in this repo
set -euo pipefail

HERE=$(cd "$(dirname "$0")" && pwd)
REPO=$(cd "$HERE/../.." && pwd)
WORK= NODES=1 HOST=127.0.0.1 NC2HOST= HEAP= AHOME=
while [ $# -gt 0 ]; do
  case $1 in
    --work) WORK=$2; shift 2 ;;
    --nodes) NODES=$2; shift 2 ;;
    --host) HOST=$2; shift 2 ;;
    --nc2-host) NC2HOST=$2; shift 2 ;;
    --heap) HEAP=$2; shift 2 ;;
    --asterix-home) AHOME=$2; shift 2 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
[ -n "$WORK" ] || { echo "--work is required" >&2; exit 2; }
[ -n "$AHOME" ] || AHOME=$(ls -d "$REPO"/asterixdb/asterix-server/target/asterix-server-*-binary-assembly/apache-asterixdb-* 2>/dev/null | head -1)
[ -x "$AHOME/bin/asterixcc" ] || { echo "no AsterixDB assembly at '$AHOME'; build first (see README)" >&2; exit 1; }
NC2HOST=${NC2HOST:-$HOST}
[ -n "$HEAP" ] || { [ "$NODES" = 2 ] && HEAP=3g || HEAP=20g; }
mkdir -p "$WORK/logs"
WORK=$(cd "$WORK" && pwd)
PIDS=$WORK/pids
[ ! -s "$PIDS" ] || { echo "$PIDS exists: run stop.sh --work $WORK first" >&2; exit 1; }

sed -e "s|@WORK@|$WORK|g" -e "s|@HOST@|$HOST|g" -e "s|@NC2HOST@|$NC2HOST|g" -e "s|@NC2PORT@|9091|g" \
    -e "s|@HEAP@|$HEAP|g" "$HERE/cc-${NODES}nc.conf.in" > "$WORK/cc.conf"

cd "$WORK"
nohup "$AHOME/bin/asterixncservice" > logs/ncservice1.out 2>&1 &
echo $! >> "$PIDS"
if [ "$NODES" = 2 ] && [ "$NC2HOST" = "$HOST" ]; then
  printf '[ncservice]\nport=9091\n' > "$WORK/ncservice2.conf"
  nohup "$AHOME/bin/asterixncservice" -config-file "$WORK/ncservice2.conf" > logs/ncservice2.out 2>&1 &
  echo $! >> "$PIDS"
fi
sleep 3
nohup "$AHOME/bin/asterixcc" -config-file "$WORK/cc.conf" > logs/cc.out 2>&1 &
echo $! >> "$PIDS"

for _ in $(seq 120); do
  if curl -s -m 3 "http://$HOST:19002/query/service" -d 'statement=select value 1;' | grep -q '"status": "success"'; then
    echo "AsterixDB up: $NODES NC(s), http://$HOST:19002, work dir $WORK"
    exit 0
  fi
  sleep 2
done
echo "AsterixDB did not come up; see $WORK/logs, then run stop.sh --work $WORK" >&2
exit 1
