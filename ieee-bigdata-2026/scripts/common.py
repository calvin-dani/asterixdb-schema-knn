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
"""Shared settings and helpers for the IEEE BigData 2026 experiment scripts."""

import requests

DV = "recallverse"

# (name, file, record count in Table II of the paper)
DATASETS = [
    ("checkin", "yelp_academic_dataset_checkin.json", 131930),
    ("business", "yelp_academic_dataset_business.json", 150346),
    ("tip", "yelp_academic_dataset_tip.json", 908915),
    ("pharma", "roam_prescription_based_prediction_org.jsonl", 239930),
    ("user", "yelp_academic_dataset_user.json", 1987897),
    ("review", "yelp_academic_dataset_review.json", 6990280),
]
NAMES = [d[0] for d in DATASETS]
FUNCS = ["COLLECTION_SCHEMA", "CURRENT_SCHEMA", "SAMPLE_SCHEMA", "QUERY_SCHEMA"]


def q(name):
    # `user` is a reserved word in SQL++.
    return "`user`" if name == "user" else name


def add_server_args(ap):
    ap.add_argument("--host", default="127.0.0.1", help="CC address (default 127.0.0.1)")
    ap.add_argument("--port", type=int, default=19002, help="CC HTTP API port (default 19002)")
    ap.add_argument("--only", nargs="*", choices=NAMES, help="run only these datasets")


class Client:
    def __init__(self, host, port):
        self.base = f"http://{host}:{port}"

    def run(self, stmt, ctx, timeout=14400):
        r = requests.post(f"{self.base}/query/service", timeout=timeout,
                          data={"statement": stmt, "client_context_id": ctx})
        body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        if r.status_code != 200 or body.get("status") not in (None, "success"):
            raise RuntimeError(f"[{ctx}] HTTP {r.status_code}: {r.text[:1500]}")
        return body

    def flush(self, dataset):
        # The connector endpoint flushes the dataset's in-memory component, so CURRENT_SCHEMA
        # (which reads the newest flushed component) sees every record.
        r = requests.get(f"{self.base}/connector", timeout=3600,
                         params={"dataverseName": DV, "datasetName": dataset})
        r.raise_for_status()

    def prepare(self, name):
        """Flush the column copy and ANALYZE the row copy (SAMPLE_SCHEMA reads the ANALYZE sample)."""
        self.flush(f"{name}_column")
        self.run(f"use {DV}; ANALYZE DATASET {q(name)};", f"analyze_{name}")


def schema_statement(func, name):
    """The call form the paper prints. CURRENT_SCHEMA needs the columnar copy of the dataset."""
    if func == "QUERY_SCHEMA":
        return f"use {DV}; QUERY_SCHEMA((SELECT VALUE t FROM {q(name)} t));"
    ds = f"{name}_column" if func == "CURRENT_SCHEMA" else name
    return f"use {DV}; {func}('Default','{DV}','{ds}');"


def unwrap(results):
    node = results[0]
    while isinstance(node, list):
        node = node[0]
    if isinstance(node, dict):
        for k in ("Schema", "schema"):
            if isinstance(node.get(k), dict):
                return node[k]
        if "$schema" in node or "type" in node or "properties" in node:
            return node
        if len(node) == 1 and isinstance(next(iter(node.values())), dict):
            return next(iter(node.values()))
    raise ValueError(f"unrecognized schema result: {str(node)[:800]}")
