#!/usr/bin/env bash
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES.
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
# http://www.apache.org/licenses/LICENSE-2.0
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
set -euo pipefail
readonly work=${1:?Prepared work}
readonly thread=${2:?Owner thread}
readonly here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work/lshf-ablation"
[[ ! -e "$work/lshf-ablation/campaign.log" ]]
exec > >(tee "$work/lshf-ablation/campaign.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/lshf-ablation/campaign.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for query in 7 5; do
  for trial in frozen:0 lz4:0 none:0 raw_separate:0 raw_fused:0 encoded_separate:0 full:0 \
               full:1 encoded_separate:1 raw_fused:1 raw_separate:1 none:1 lz4:1; do
    IFS=: read -r mode repeat <<< "$trial"
    python3 "$here/run_ablation.py" --work "$work" --thread-id "$thread" \
      --query "$query" --mode "$mode" --label "q$query-$mode-$repeat"
  done
done
