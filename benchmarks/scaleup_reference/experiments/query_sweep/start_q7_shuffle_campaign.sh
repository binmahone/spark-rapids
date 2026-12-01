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
readonly round=${3:-initial}
case "$round" in
  initial) entries=(A0:none B0:lz4 C0:arena C1:arena B1:lz4 A1:none); log=campaign ;;
  confirmation)
    [[ $(cat "$work/q7-shuffle/campaign.exit") == 0 ]]
    entries=(A2:none B2:lz4 C2:arena C3:arena B3:lz4 A3:none)
    log=campaign-confirmation ;;
  *) exit 2 ;;
esac
readonly here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work/q7-shuffle"
[[ ! -e "$work/q7-shuffle/$log.log" ]]
exec > >(tee "$work/q7-shuffle/$log.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/q7-shuffle/$log.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for entry in "${entries[@]}"; do
  python3 "$here/run_q7_shuffle_campaign.py" --work "$work" --thread-id "$thread" \
    --label "${entry%%:*}" --mode "${entry##*:}"
done
