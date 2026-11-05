#!/usr/bin/env python3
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
"""Exp. 4 (AsterixDB side): runtime of the four schema-inference functions per dataset.

Protocol from the paper: run each call --runs times (default 11), drop the first run, report the
mean and standard deviation of the rest. With --drop-caches the Linux page cache is cleared before
every run (needs passwordless sudo, and only clears the machine this script runs on).

The times are the server-side `executionTime` and `elapsedTime` from each response's metrics.
Pass --prep once after loading (flush + ANALYZE), so CURRENT_SCHEMA and SAMPLE_SCHEMA have
something to read.
"""

import argparse
import csv
import re
import statistics
import subprocess
import sys
from pathlib import Path

from common import DATASETS, FUNCS, Client, add_server_args, schema_statement

UNITS = {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1.0, "m": 60.0, "h": 3600.0}


def seconds(text):
    # AsterixDB prints durations such as "148.57ms" or "1.2s".
    m = re.fullmatch(r"([0-9.]+)\s*([a-zµ]+)", str(text).strip())
    if not m or m.group(2) not in UNITS:
        raise ValueError(f"unparsed duration {text!r}")
    return float(m.group(1)) * UNITS[m.group(2)]


def drop_caches():
    subprocess.run(["sudo", "-n", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    add_server_args(ap)
    ap.add_argument("--out", required=True, type=Path, help="output directory")
    ap.add_argument("--runs", type=int, default=11, help="runs per call; the first is dropped (default 11)")
    ap.add_argument("--funcs", nargs="*", default=FUNCS, choices=FUNCS)
    ap.add_argument("--drop-caches", action="store_true", help="clear the page cache before each run")
    ap.add_argument("--prep", action="store_true", help="flush column datasets and ANALYZE first")
    a = ap.parse_args()
    if a.runs < 2:
        ap.error("--runs must be at least 2 (the first run is dropped)")
    c = Client(a.host, a.port)
    a.out.mkdir(parents=True, exist_ok=True)
    if a.prep:
        for name, _, _ in DATASETS:
            if not a.only or name in a.only:
                c.prepare(name)
                print(f"{name}: flushed + analyzed", flush=True)

    raw_path, summary_path = a.out / "exp4_runs.csv", a.out / "exp4_summary.csv"
    summary = []
    with raw_path.open("w", newline="") as raw:
        w = csv.writer(raw)
        w.writerow(["dataset", "function", "run", "execution_s", "elapsed_s"])
        for name, _, _ in DATASETS:
            if a.only and name not in a.only:
                continue
            for func in a.funcs:
                stmt = schema_statement(func, name)
                ex, el = [], []
                for run in range(1, a.runs + 1):
                    if a.drop_caches:
                        drop_caches()
                    m = c.run(stmt, f"t_{name}_{func}_{run}").get("metrics", {})
                    e1, e2 = seconds(m["executionTime"]), seconds(m["elapsedTime"])
                    w.writerow([name, func, run, f"{e1:.6f}", f"{e2:.6f}"])
                    if run > 1:
                        ex.append(e1)
                        el.append(e2)
                sd = statistics.stdev(ex) if len(ex) > 1 else 0.0
                summary.append([name, func, len(ex), f"{statistics.mean(ex):.4f}", f"{sd:.4f}",
                                f"{statistics.mean(el):.4f}"])
                print(f"{name:9s} {func:18s} execution mean {statistics.mean(ex):.4f}s sd {sd:.4f}s "
                      f"(n={len(ex)})", flush=True)
    with summary_path.open("w", newline="") as f:
        w = csv.writer(f)
        w.writerow(["dataset", "function", "n", "execution_mean_s", "execution_sd_s", "elapsed_mean_s"])
        w.writerows(summary)
    print(f"wrote {raw_path} and {summary_path}")
    print("EXP4 DONE", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
