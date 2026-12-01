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
set -euo pipefail
readonly work=${1:?Prepared work}
readonly thread=${2:?Owner thread}
readonly here=$(cd "$(dirname "$0")" && pwd)
readonly out="$work/lshf-ablation-native"
mkdir -p "$out"
if [[ -f "$out/build.exit" ]]; then
  previous="$out/attempt-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir "$previous"
  mv "$out/build.log" "$out/build.exit" "$previous/"
  for log in "$out"/test-*.log; do [[ ! -f "$log" ]] || mv "$log" "$previous/"; done
fi
exec > >(tee "$out/build.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$out/build.exit"' EXIT
readonly sdk="$work/native-concat"
readonly nvcomp="$work/lshf-native/nvcomp"
python3 - "$work" "$thread" <<'CHECK'
import hashlib,json,pathlib,subprocess,sys
w=pathlib.Path(sys.argv[1])
assert json.loads((w/'evidence/owner.json').read_text())['thread_id']==sys.argv[2]
assert not subprocess.check_output(['nvidia-smi','--query-compute-apps=pid','--format=csv,noheader'],text=True).strip()
assert json.loads((w/'native-concat/sdk-manifest.json').read_text())['cudf_revision']=='5a2cad06ba5ef1b77a5cc3f1fc61fc0cee5bf57c'
digest=hashlib.sha256()
with (w/'native-concat/lib/libcudf.so').open('rb') as f:
 for block in iter(lambda:f.read(8*1024*1024),b''): digest.update(block)
assert digest.hexdigest()=='8a07e08432d9afbe80d1db24c69ce67e9a05048c703f7d65a1514dfc5620e9a3'
CHECK
readonly cuda=/usr/local/cuda-13.1
common=(-std=c++20 -O3 -DNDEBUG --extended-lambda --expt-relaxed-constexpr \
  --default-stream per-thread -DCUDA_API_PER_THREAD_DEFAULT_STREAM=1 \
  -DCUDF_USE_PER_THREAD_DEFAULT_STREAM=1 -arch=sm_120 -ccbin g++-12 \
  -I"$sdk/include" -I"$sdk/cudf/cpp/include" -I"$sdk/CCCL/libcudacxx/include" \
  -I"$sdk/CCCL/thrust" -I"$sdk/CCCL/cub" -I"$sdk/rmm/cpp/include" \
  -I"$sdk/nvtx3/c/include" -I"$sdk/rapids_logger/include" -I"$sdk/spdlog/include" \
  -I"$nvcomp/include")
printf '%s\n' '{ global: Java_com_nvidia_spark_rapids_LshfNative_*; *rmm*; local: *; };' > "$out/exports.map"
"$cuda/bin/nvcc" "${common[@]}" -Xcompiler -fPIC -c "$here/lenc_shuffle.cu" -o "$out/lenc_shuffle.o"
"$cuda/bin/nvcc" "${common[@]}" -shared -Xcompiler -fPIC \
  -I"$work/jdk17/include" -I"$work/jdk17/include/linux" \
  -I"$sdk/cudf/java/src/main/native/include" -I"$sdk/cudf/java/src/main/native/src" \
  "$out/lenc_shuffle.o" "$here/lshf_jni.cpp" \
  -L"$sdk/lib" -lcudf -L"$nvcomp/lib" -lnvcomp_static \
  -Xlinker -rpath -Xlinker "$sdk/lib" \
  -Xlinker --version-script -Xlinker "$out/exports.map" \
  -Xlinker --exclude-libs -Xlinker libnvcomp_static.a \
  -Xlinker -z -Xlinker defs -ldl -lpthread -lrt -o "$out/liblshf.so"
readonly repo=$(git -C "$here" rev-parse --show-toplevel)
readonly engine="$work/artifacts/decimal-null-copy/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar"
mkdir -p "$out/classes"
"$work/jdk17/bin/javac" --release 8 -cp "$engine" -d "$out/classes" \
  "$repo/sql-plugin/src/main/java/com/nvidia/spark/rapids/LshfNative.java" "$here/LshfNativeTest.java"
for raw in 0 1; do
  for separate in 0 1; do
    for allocator in pool async; do
      LSHF_ABLATION_RAW="$raw" LSHF_ABLATION_SEPARATE_DECODE="$separate" \
        CUDA_VISIBLE_DEVICES=0 "$work/jdk17/bin/java" \
        -Dai.rapids.cudf.lib-native-dir="$sdk/lib" -Dcom.nvidia.rapids.lshf.library="$out/liblshf.so" \
        -cp "$out/classes:$engine:$work/spark-venv/lib/python3.10/site-packages/pyspark/jars/*" \
        com.nvidia.spark.rapids.LshfNativeTest "$allocator" \
        2>&1 | tee "$out/test-raw$raw-separate$separate-$allocator.log"
    done
  done
done
python3 - "$out" "$repo" <<'CHECK'
import hashlib,json,pathlib,subprocess,sys
out,repo=map(pathlib.Path,sys.argv[1:])
for raw in (0,1):
 for separate in (0,1):
  for allocator in ('pool','async'):
   log=(out/f'test-raw{raw}-separate{separate}-{allocator}.log').read_text()
   assert 'LSHF_ROUNDTRIP_PASSED cases=20' in log
   assert f'LSHF_ABLATION_ENCODE raw={raw}' in log
   assert f'LSHF_ABLATION_DECODE separate={separate}' in log
hasher=hashlib.sha256()
with (out/'liblshf.so').open('rb') as f:
 for block in iter(lambda:f.read(8*1024*1024),b''): hasher.update(block)
digest=hasher.hexdigest()
record={'source_revision':subprocess.check_output(['git','-C',str(repo),'rev-parse','HEAD'],text=True).strip(),
 'native_sha256':digest,'roundtrip_cases':160,'raw_values':[0,1],'separate_decode_values':[0,1],
 'allocators':['pool','async'],'engine_unchanged':True}
(out/'manifest.json').write_text(json.dumps(record,indent=2)+'\n')
print(json.dumps(record))
CHECK
sha256sum "$out/liblshf.so" "$work/lshf-native/nvcomp.tar.xz" > "$out/artifacts.sha256"
