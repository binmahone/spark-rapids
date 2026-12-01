#!/usr/bin/env bash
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
