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
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
readonly work=${1:?Prepared work directory}
readonly thread=${2:?Owner thread}
readonly here=$(cd "$(dirname "$0")" && pwd)
[[ $(cat "$work/q7-shuffle/stitch-campaign.exit") == 0 ]]
[[ ! -e "$work/q7-shuffle/kernel-campaign.log" ]]
exec > >(tee "$work/q7-shuffle/kernel-campaign.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/q7-shuffle/kernel-campaign.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for entry in G0:none H0:control I0:kernel I1:kernel H1:control G1:none; do
  mode=${entry##*:}
  options=()
  if [[ "$mode" != none ]]; then
    options=(--stitch-copy "$mode" --stitch-artifacts lz4-stitch-copy-kernel)
    mode=lz4
  fi
  python3 "$here/run_q7_shuffle_campaign.py" --work "$work" --thread-id "$thread" \
    --label "${entry%%:*}" --mode "$mode" "${options[@]}"
done
