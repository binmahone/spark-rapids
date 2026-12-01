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
readonly source=${2:?Pinned experiment source}
readonly here="$source/benchmarks/scaleup_reference/experiments/query_sweep/lshf"
readonly sdk="$work/native-concat"
readonly tested="$work/lshf-native"
readonly out="$tested/offset-mutation"
mkdir "$out"
exec > >(tee "$out/build.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$out/build.exit"' EXIT
python3 - "$here/lenc_shuffle.cu" "$out/lenc_shuffle.cu" <<'PY'
from pathlib import Path
import sys
s=Path(sys.argv[1]).read_text()
assert s.count('cv.data<int16_t>()')==2
Path(sys.argv[2]).write_text(s.replace('cv.data<int16_t>()','cv.data<int16_t>() + cv.offset()'))
PY
readonly cuda=/usr/local/cuda-13.1
common=(-std=c++20 -O3 -DNDEBUG --extended-lambda --expt-relaxed-constexpr \
  --default-stream per-thread -DCUDA_API_PER_THREAD_DEFAULT_STREAM=1 \
  -DCUDF_USE_PER_THREAD_DEFAULT_STREAM=1 -arch=sm_120 -ccbin g++-12 \
  -I"$sdk/include" -I"$sdk/cudf/cpp/include" -I"$sdk/CCCL/libcudacxx/include" \
  -I"$sdk/CCCL/thrust" -I"$sdk/CCCL/cub" -I"$sdk/rmm/cpp/include" \
  -I"$sdk/nvtx3/c/include" -I"$sdk/rapids_logger/include" -I"$sdk/spdlog/include" \
  -I"$tested/nvcomp/include" -I"$here")
"$cuda/bin/nvcc" "${common[@]}" -Xcompiler -fPIC -c "$out/lenc_shuffle.cu" -o "$out/lenc_shuffle.o"
"$cuda/bin/nvcc" "${common[@]}" -shared -Xcompiler -fPIC \
  -I"$work/jdk17/include" -I"$work/jdk17/include/linux" \
  -I"$sdk/cudf/java/src/main/native/include" -I"$sdk/cudf/java/src/main/native/src" \
  "$out/lenc_shuffle.o" "$here/lshf_jni.cpp" -L"$sdk/lib" -lcudf \
  -L"$tested/nvcomp/lib" -lnvcomp_static -Xlinker -rpath -Xlinker "$sdk/lib" \
  -Xlinker --version-script -Xlinker "$tested/exports.map" \
  -Xlinker --exclude-libs -Xlinker libnvcomp_static.a -Xlinker -z -Xlinker defs \
  -ldl -lpthread -lrt -o "$out/liblshf-mutant.so"
set +e
CUDA_VISIBLE_DEVICES=0 "$work/jdk17/bin/java" \
  -Dai.rapids.cudf.lib-native-dir="$sdk/lib" \
  -Dcom.nvidia.rapids.lshf.library="$out/liblshf-mutant.so" \
  -cp "$tested/classes:$work/artifacts/decimal-null-copy/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar:$work/spark-venv/lib/python3.10/site-packages/pyspark/jars/*" \
  com.nvidia.spark.rapids.LshfNativeTest pool > "$out/test.log" 2>&1
code=$?
set -e
python3 - "$out/test.log" "$code" <<'PY'
from pathlib import Path
import sys
s=Path(sys.argv[1]).read_text()
assert int(sys.argv[2])!=0
assert 'Value differs column=0 row=0 expected=20 actual=30' in s, s
print('LSHF_OFFSET_MUTATION_REJECTED')
PY
sha256sum "$out/liblshf-mutant.so" "$tested/liblshf.so" > "$out/artifacts.sha256"
