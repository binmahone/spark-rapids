#!/usr/bin/env bash
set -euo pipefail
readonly work=${1:?Prepared work}
readonly thread=${2:?Owner thread}
readonly here=$(cd "$(dirname "$0")" && pwd)
readonly source=$(git -C "$here" rev-parse --show-toplevel)
readonly out="$work/lshf-engine-build"
mkdir -p "$out" "$work/tools"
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
bash "$source/benchmarks/scaleup_reference/scripts/build.sh" amd64
mkdir -p "$work/artifacts/lshf"
cp --reflink=never "$source/.build/artifacts/amd64/"* "$work/artifacts/lshf/"
