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
mkdir -p "$work/lshf-interactions"
[[ ! -e "$work/lshf-interactions/campaign.log" ]]
exec > >(tee "$work/lshf-interactions/campaign.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/lshf-interactions/campaign.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for query in 7 5; do
  for trial in original:lz4:0 selected:lz4:0 original:lshf:0 selected:lshf:0 \
               selected:lshf:1 original:lshf:1 selected:lz4:1 original:lz4:1; do
    IFS=: read -r variant mode repeat <<< "$trial"
    python3 "$here/run_interaction.py" --work "$work" --thread-id "$thread" \
      --query "$query" --variant "$variant" --mode "$mode" \
      --label "q$query-$variant-$mode-$repeat"
  done
done
for mode in lz4 lshf; do
  python3 "$here/run_interaction.py" --work "$work" --thread-id "$thread" \
    --query 5 --variant order_keys --mode "$mode" --label "q5-order_keys-$mode-0"
done
