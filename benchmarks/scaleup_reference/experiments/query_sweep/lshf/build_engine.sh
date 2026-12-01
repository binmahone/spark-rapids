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
readonly source=$(git -C "$here" rev-parse --show-toplevel)
readonly out="$work/lshf-engine-build"
mkdir -p "$out" "$work/tools"
if [[ -f "$out/build.exit" ]]; then
  previous="$out/attempt-$(date -u +%Y%m%dT%H%M%SZ)"
  mkdir "$previous"
  mv "$out/build.log" "$out/build.exit" "$previous/"
fi
exec > >(tee "$out/build.log") 2>&1
trap 'code=$?; printf "%s\n" "$code" > "$out/build.exit"' EXIT
python3 - "$work/evidence/owner.json" "$thread" <<'PY'
import json,sys
assert json.load(open(sys.argv[1]))['thread_id']==sys.argv[2]
PY
readonly maven=apache-maven-3.9.9
if [[ ! -x "$work/tools/$maven/bin/mvn" ]]; then
  curl --fail --location --retry 3 \
    "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.9/$maven-bin.tar.gz" \
    -o "$work/tools/$maven-bin.tar.gz"
  curl --fail --location --retry 3 \
    "https://repo.maven.apache.org/maven2/org/apache/maven/apache-maven/3.9.9/$maven-bin.tar.gz.sha512" \
    -o "$work/tools/$maven-bin.tar.gz.sha512"
  python3 - "$work/tools/$maven-bin.tar.gz" <<'PY'
import hashlib,pathlib,sys
p=pathlib.Path(sys.argv[1])
assert hashlib.sha512(p.read_bytes()).hexdigest()==pathlib.Path(str(p)+'.sha512').read_text().split()[0]
PY
  tar -xzf "$work/tools/$maven-bin.tar.gz" -C "$work/tools"
fi
export JAVA_HOME="$work/jdk17"
export BUILD_JAVA_HOME="$JAVA_HOME"
export PATH="$JAVA_HOME/bin:$work/tools/$maven/bin:$PATH"
export MAVEN_REPOSITORY="$work/maven-repository"
export PRIVATE_SOURCE="$work/source-private"
export CUDA_VISIBLE_DEVICES=1
if [[ ! -d "$PRIVATE_SOURCE/.git" ]]; then
  git clone "$work/evidence/copy-stream-private.bundle" "$PRIVATE_SOURCE"
fi
git -C "$PRIVATE_SOURCE" checkout --detach fe7a2e4c261bff14dd95c331d6a4384a44cad842
test -z "$(git -C "$PRIVATE_SOURCE" status --porcelain)"
test -z "$(git -C "$source" status --porcelain)"
python3 - "$source" "$out" <<'PY'
import json,pathlib,subprocess,sys
source,out=map(pathlib.Path,sys.argv[1:])
baseline='cac64336424d02a38f3421e577783bb8bd170749'
allowed={
 'sql-plugin/src/main/java/com/nvidia/spark/rapids/LshfNative.java',
 'sql-plugin/src/main/scala/com/nvidia/spark/rapids/GpuPartitioning.scala',
 'sql-plugin/src/main/scala/com/nvidia/spark/rapids/GpuCoalesceBatches.scala',
 'sql-plugin/src/main/scala/com/nvidia/spark/rapids/MetaUtils.scala'}
changed=set(subprocess.check_output(['git','-C',str(source),'diff','--name-only',baseline,'HEAD',
 '--','.',':!benchmarks',':!pom.xml',':!scala2.13/pom.xml'],text=True).splitlines())
assert changed==allowed, changed.symmetric_difference(allowed)
(out/'source-scope.json').write_text(json.dumps({'baseline':baseline,
 'changed_engine_files':sorted(changed),'excluded':'Benchmark scripts and license-only POM changes'},indent=2)+'\n')
PY
bash "$source/benchmarks/scaleup_reference/scripts/build.sh" amd64
mkdir -p "$work/artifacts/lshf"
cp --reflink=never "$source/.build/artifacts/amd64/"* "$work/artifacts/lshf/"
