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
readonly mode=${3:?none, lz4, or arena}
readonly stitch=${4:-}
[[ "$mode" == none || "$mode" == lz4 || "$mode" == arena ]]
[[ -z "$stitch" || ( ( "$stitch" == batch || "$stitch" == kernel ) && "$mode" == lz4 ) ]]
readonly here=$(cd "$(dirname "$0")" && pwd)
readonly scratch=$(python3 -c 'import json,sys;print(json.load(open(sys.argv[1]))["scratch_root"])' \
  "$work/evidence/deployment.json")
suffix="$mode-focused"
options=()
if [[ -n "$stitch" ]]; then
  suffix+="-stitch-$stitch"
  options=(--stitch-copy "$stitch")
  if [[ "$stitch" == kernel ]]; then
    options+=(--stitch-artifacts lz4-stitch-copy-kernel)
  fi
fi
readonly trace="$scratch/q7-shuffle-trace-$suffix"
[[ ! -e "$trace" ]]
mkdir "$trace"
exec > >(tee "$trace/launch.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$trace/exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
export TMPDIR="$trace"
ulimit -n 65536
nsys profile --trace=cuda,nvtx --cuda-trace-scope=process-tree \
  --sample=none --cpuctxsw=none --cuda-event-trace=false --duration=300 --stop-on-exit=true \
  --kill=none --wait=primary --output="$trace/q7" \
  python3 "$here/run_q7_shuffle_campaign.py" --work "$work" --thread-id "$thread" \
  --label "trace-$suffix" --mode "$mode" --nvtx --focused-nvtx "${options[@]}"

nsys export --type=sqlite --output="$trace/q7.sqlite" "$trace/q7.nsys-rep"
