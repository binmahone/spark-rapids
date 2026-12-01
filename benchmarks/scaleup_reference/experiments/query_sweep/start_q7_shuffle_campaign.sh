#!/usr/bin/env bash
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
readonly work=${1:?Prepared work directory}
readonly thread=${2:?Owner thread}
readonly here=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$work/q7-shuffle"
[[ ! -e "$work/q7-shuffle/campaign.log" ]]
exec > >(tee "$work/q7-shuffle/campaign.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/q7-shuffle/campaign.exit"' EXIT
export CODEX_THREAD_ID="$thread"
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
ulimit -n 65536
for entry in A0:none B0:lz4 C0:arena C1:arena B1:lz4 A1:none; do
  python3 "$here/run_q7_shuffle_campaign.py" --work "$work" --thread-id "$thread" \
    --label "${entry%%:*}" --mode "${entry##*:}"
done
