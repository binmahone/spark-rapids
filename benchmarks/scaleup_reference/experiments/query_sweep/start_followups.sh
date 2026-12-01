#!/usr/bin/env bash
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# 
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# 
#     http://www.apache.org/licenses/LICENSE-2.0
# 
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
set -euo pipefail
readonly work=${1:?Absolute retained work directory is required}
readonly here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work/followups"
exec > >(tee "$work/evidence/followups.log") 2>&1
ulimit -n 65536
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
python3 "$here/../runtime_prefilter/monitor_host.py" --work "$work" --output "$work/evidence/followups-host-monitor.jsonl" &
monitor_pid=$!
finish() {
    code=$?
    kill -TERM "$monitor_pid" 2>/dev/null || true
    wait "$monitor_pid" || true
    printf '%s\n' "$code" > "$work/evidence/followups.exit"
}
trap finish EXIT
"$work/spark-venv/bin/python" "$here/toy_oracle.py" --output "$work/followups/toy-oracle.json" > "$work/followups/toy-oracle.log" 2>&1
python3 "$here/run_followups.py" --work "$work"
