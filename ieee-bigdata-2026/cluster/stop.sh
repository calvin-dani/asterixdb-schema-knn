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
# Stop the cluster that start.sh started in --work DIR. Data stays in DIR.
#
#   stop.sh --work DIR [--host ADDR]
set -uo pipefail

WORK= HOST=127.0.0.1
while [ $# -gt 0 ]; do
  case $1 in
    --work) WORK=$2; shift 2 ;;
    --host) HOST=$2; shift 2 ;;
    *) echo "unknown argument $1" >&2; exit 2 ;;
  esac
done
[ -n "$WORK" ] || { echo "--work is required" >&2; exit 2; }
PIDS=$WORK/pids

# A clean shutdown stops the NCs and the CC; the PID file only catches what is left, and only
# processes this script's start.sh launched, so nothing else on the machine is touched.
curl -s -m 60 -X POST "http://$HOST:19002/admin/shutdown?all=true" > /dev/null
sleep 10
if [ -f "$PIDS" ]; then
  while read -r pid; do
    kill "$pid" 2> /dev/null && echo "stopped leftover process $pid"
  done < "$PIDS"
  rm -f "$PIDS"
fi
echo "stopped"
