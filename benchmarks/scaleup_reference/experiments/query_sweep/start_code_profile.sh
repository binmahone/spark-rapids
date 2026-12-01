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
readonly label=${3:?Unique capture label}
readonly mode=${4:?control, stacks or native-io}
readonly queries=${5:-8,18,5}
readonly nvcomp_policy=${6:-}
readonly concat_implementation=${7:-}
readonly scan_copy_implementation=${8:-}
readonly packed_view=${9:-false}
readonly mmap_policy=${10:-}
readonly pinned_copy_threshold=${11:-}
readonly shuffle_copy_implementation=${12:-}
readonly frozen_native_directory=${13:-false}
readonly codec_library=${14:-}
readonly codec_library_layout=${15:-standalone}
readonly native_io_nice=${16:-}
readonly cuda_wait_policy=${17:-}
readonly ucx_preserve_context=${18:-false}
readonly queue_index_probe=${19:-}
readonly device_view_staging=${20:-}
decoder_args=()
if [[ -n "$device_view_staging" ]]; then decoder_args+=(--device-view-staging "$device_view_staging"); fi
if [[ -n "$queue_index_probe" ]]; then decoder_args+=(--queue-index-probe "$queue_index_probe"); fi
if [[ "$ucx_preserve_context" == true ]]; then decoder_args+=(--ucx-preserve-context); else [[ "$ucx_preserve_context" == false ]]; fi
if [[ -n "$cuda_wait_policy" ]]; then decoder_args+=(--cuda-wait-policy "$cuda_wait_policy"); fi
if [[ -n "$native_io_nice" ]]; then decoder_args+=(--native-io-nice "$native_io_nice"); fi
if [[ -n "$codec_library" ]]; then
  decoder_args+=(--codec-library "$codec_library" --codec-library-layout "$codec_library_layout")
fi
if [[ "$frozen_native_directory" == true ]]; then
  decoder_args+=(--frozen-native-directory)
else
  [[ "$frozen_native_directory" == false ]]
fi
if [[ -n "$shuffle_copy_implementation" ]]; then decoder_args+=(--shuffle-copy-implementation "$shuffle_copy_implementation"); fi
if [[ -n "$pinned_copy_threshold" ]]; then decoder_args+=(--pinned-copy-threshold "$pinned_copy_threshold"); fi
if [[ -n "$nvcomp_policy" ]]; then
  decoder_args+=(--nvcomp-policy "$nvcomp_policy")
fi
if [[ -n "$mmap_policy" ]]; then
  decoder_args+=(--mmap-policy "$mmap_policy")
fi
if [[ -n "$concat_implementation" ]]; then
  decoder_args+=(--concat-implementation "$concat_implementation")
fi
if [[ -n "$scan_copy_implementation" ]]; then
  decoder_args+=(--scan-copy-implementation "$scan_copy_implementation")
fi
if [[ "$packed_view" == true ]]; then
  decoder_args+=(--packed-view)
else
  [[ "$packed_view" == false ]]
fi
readonly here=$(cd "$(dirname "$0")" && pwd)
[[ ! -e "$work/evidence/code-profile-$label.log" ]] || exit 1
exec > >(tee "$work/evidence/code-profile-$label.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$work/evidence/code-profile-'"$label"'.exit"' EXIT
ulimit -n 65536
export JAVA_HOME="$work/jdk17"
export PYSPARK_PYTHON=/usr/bin/python3
python3 "$here/run_code_profile.py" --work "$work" --thread-id "$thread" \
  --label "$label" --mode "$mode" --queries "$queries" "${decoder_args[@]}"
