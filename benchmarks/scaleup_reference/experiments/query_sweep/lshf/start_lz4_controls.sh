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
[[ $(cat "$work/lshf-trials/q5-campaign.exit") == 0 ]]
[[ $(cat "$work/lshf-trials/q7-campaign.exit") == 0 ]]
[[ ! -e "$work/lshf-trials/lz4-controls.log" ]]
exec > >(tee "$work/lshf-trials/lz4-controls.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/lshf-trials/lz4-controls.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for trial in 5:C0 7:C0 7:C1 5:C1; do
  python3 "$here/run_case.py" --work "$work" --thread-id "$thread" \
    --query "${trial%%:*}" --mode lz4 --label "q${trial%%:*}-${trial##*:}"
done
