#!/usr/bin/env python3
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
"""Build the scoped compressed-chunk copy probe and require a no-op mutation to fail."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
p.add_argument('--kernel', action='store_true')
a = p.parse_args()
w = a.work
here = Path(__file__).resolve().parent
out = w / ('lz4-stitch-copy-kernel' if a.kernel else 'lz4-stitch-copy')
out.mkdir(exist_ok=False)
assert not subprocess.check_output(['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader'], text=True).strip()
engine = w / 'artifacts/decimal-null-copy/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar'
sha = lambda path: hashlib.sha256(path.read_bytes()).hexdigest()
assert sha(engine) == 'ec38a58426e662ce99a433e806a66fa927bb011c014465a5df0b0c31ded4d1cc'
spark = Path(json.loads((w / 'evidence/deployment.json').read_text())['spark_home']) / 'jars'
asm, = spark.glob('xbean-asm9-shaded-*.jar')
jdk = w / 'jdk17'
classes = out / 'classes'
classes.mkdir()
commands = []
def run(command, label, check=True):
    commands.append(command)
    with (out / (label + '.log')).open('x') as log:
        return subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=check, timeout=180)
run([str(jdk / 'bin/javac'), '--release', '8', '-cp', str(engine) + ':' + str(asm),
     '-d', str(classes), str(here / 'Lz4StitchCopyProbe.java'),
     str(here / 'Lz4StitchCopyProbeTest.java')], 'javac')
agent = out / 'lz4-stitch-copy.jar'
with zipfile.ZipFile(agent, 'w', compression=zipfile.ZIP_DEFLATED) as z:
    z.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\n'
               'Premain-Class: com.nvidia.spark.rapids.experiments.Lz4StitchCopyProbe\n\n')
    for c in classes.rglob('*.class'):
        z.write(c, str(c.relative_to(classes)))
    with zipfile.ZipFile(asm) as dep:
        for name in dep.namelist():
            if name.startswith('org/apache/xbean/asm9/') and name.endswith('.class'):
                z.writestr(name, dep.read(name))
base = ['g++', '-std=c++17', '-O3', '-shared', '-fPIC', '-DCUDA_API_PER_THREAD_DEFAULT_STREAM=1',
        '-I' + str(jdk / 'include'), '-I' + str(jdk / 'include/linux'),
        '-I/usr/local/cuda-13.0/include', str(here / 'lz4_stitch_copy_probe.cpp'),
        '-L/usr/local/cuda-13.0/lib64', '-Wl,-rpath,/usr/local/cuda-13.0/lib64', '-lcudart']
if a.kernel:
    capabilities = set(subprocess.check_output(['nvidia-smi', '--query-gpu=compute_cap',
                                               '--format=csv,noheader'], text=True).split())
    assert capabilities == {'12.0'}, capabilities
    base = ['/usr/local/cuda-13.0/bin/nvcc', '-std=c++17', '-O3', '-shared',
            '-Xcompiler=-fPIC', '-arch=sm_120', '--default-stream=per-thread',
            '-DCUDA_API_PER_THREAD_DEFAULT_STREAM=1',
            '-I' + str(jdk / 'include'), '-I' + str(jdk / 'include/linux'),
            str(here / 'lz4_stitch_copy_probe.cpp'), str(here / 'lz4_stitch_copy_kernel.cu'),
            '--cudart=shared', '-Xlinker=-rpath,/usr/local/cuda-13.0/lib64']
for suffix, flags in (('', []), ('-noop', ['-DSTITCH_COPY_TEST_NOOP'])):
    run(base + flags + ['-o', str(out / ('liblz4_stitch_copy' + suffix + '.so'))], 'native' + suffix)
cases = [('control', 'control', ''), ('batch', 'batch', ''), ('noop', 'batch', '-noop')]
if a.kernel:
    cases += [('kernel', 'kernel', ''), ('kernel-async', 'kernel', ''),
              ('kernel-noop', 'kernel', '-noop')]
for label, mode, suffix in cases:
    result = run([str(jdk / 'bin/java'), '-ea', '-Xverify:all',
         '-javaagent:' + str(agent) + '=' + mode + ',' + str(out / ('liblz4_stitch_copy' + suffix + '.so')),
         '-cp', str(agent) + ':' + str(engine) + ':' + str(spark / '*'),
         'com.nvidia.spark.rapids.experiments.Lz4StitchCopyProbeTest']
         + (['async'] if label.endswith('async') else []), 'test-' + label, check=False)
    log = (out / ('test-' + label + '.log')).read_text()
    if label.endswith('noop'):
        assert result.returncode != 0 and 'STITCH_COPY_BYTES' in log, log[-2000:]
    else:
        assert result.returncode == 0 and 'STITCH_TESTS_PASSED' in log, log[-2000:]
        assert 'STITCH_COPY_TRANSFORM matched=true' in log, log[-2000:]
        if mode == 'batch':
            assert 'STITCH_BATCH_API_SUBMITTED copies=' in log
        if mode == 'kernel':
            assert 'STITCH_KERNEL_SUBMITTED copies=' in log
manifest = {'engine_sha256': sha(engine), 'source_revision': subprocess.check_output(
    ['git', '-C', str(here), 'rev-parse', 'HEAD'], text=True).strip(),
    'source_dirty': bool(subprocess.check_output(['git', '-C', str(here), 'status', '--porcelain'], text=True)),
    'artifacts': {name: sha(out / name) for name in ('lz4-stitch-copy.jar', 'liblz4_stitch_copy.so')},
    'gpu_tests_passed': True, 'noop_mutation_rejected': True, 'kernel_tested': a.kernel,
    'commands': commands,
    'limits': ['Only BatchedCompressor.stitchOutput changes; codec format, allocation and ownership are retained.',
               'Copies in this call site have disjoint destinations and no dependencies within the batch.',
               'CUDA 13 runtime and driver support are required; unsupported calls fail explicitly.',
               'The kernel prototype targets compute capability 12.0 and uses RMM-owned stream-ordered metadata.']}
(out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print(json.dumps({k:v for k,v in manifest.items() if k != 'commands'}, indent=2))
