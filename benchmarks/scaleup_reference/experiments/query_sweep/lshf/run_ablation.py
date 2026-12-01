#!/usr/bin/env python3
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
"""Run a native codec ablation with frozen SQL, JAR, and host configuration."""
import argparse
from dataclasses import replace
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
sys.path.insert(0, str(HERE.parents[2] / 'scripts'))
from common import read, sha, write
from critical_path_variants import controls
from run_screen import launch_group
from variants import Variant, original

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
p.add_argument('--thread-id', required=True)
p.add_argument('--query', type=int, choices=(5, 7), required=True)
p.add_argument('--mode', choices=('lz4', 'none', 'full', 'raw_fused', 'encoded_separate', 'raw_separate', 'frozen'), required=True)
p.add_argument('--label', required=True)
a = p.parse_args()
assert re.fullmatch('[A-Za-z0-9_-]+', a.label)
owner = read(a.work / 'evidence/owner.json')
assert owner['thread_id'] == a.thread_id == os.environ['CODEX_THREAD_ID']
assert not subprocess.check_output(['nvidia-smi', '--query-compute-apps=pid',
                                    '--format=csv,noheader'], text=True).strip()
assert Path('/proc/sys/vm/watermark_scale_factor').read_text().strip() == '10'
assert int(Path('/sys/kernel/mm/lru_gen/enabled').read_text().strip(), 0) == 7
assert (a.work / 'lshf-ablation-native/build.exit').read_text().strip() == '0'
manifest = read(a.work / 'lshf-ablation-native/manifest.json')
assert manifest['roundtrip_cases'] == 160
base = controls()[a.query]
selected = Variant(a.query, 'baseline', original(a.query), 'Frozen original SQL',
                   overrides={**base.overrides, 'spark.rapids.sql.join.hashTable.reuse': 'false'})
raw = a.mode in ('raw_fused', 'raw_separate')
separate = a.mode in ('encoded_separate', 'raw_separate')
active = a.mode not in ('lz4', 'none')
for name, value in (('LSHF_ABLATION_RAW',raw), ('LSHF_ABLATION_SEPARATE_DECODE',separate)):
    os.environ[name] = str(int(value))
library = a.work / ('lshf-native' if a.mode == 'frozen' else 'lshf-ablation-native') / 'liblshf.so'
assert sha(library) == ('e790d9590cff5b91d6c6979724ae97a4681c307321834c24c41bd90fae2fcc42'
                       if a.mode == 'frozen' else manifest['native_sha256'])
assert sha(a.work / 'artifacts/lshf/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar') == (
    '39d1afcb18301834131c86275b400f2106e42a02a0f959d7e78c8deceb79c9dc')
directory = a.work / 'lshf-ablation' / a.label
directory.mkdir(parents=True, exist_ok=False)
state = {'status': 'running', 'owner': owner, 'query': a.query, 'mode': a.mode, 'variant': 'original', 'raw':raw, 'separate':separate, 'case_name': selected.name,
         'started_unix_ns': time.time_ns(), 'native_sha256': sha(library)}
write(directory / 'state.json', state)
def interrupt(signum, frame):
    raise InterruptedError('Signal ' + str(signum))
for signum in (signal.SIGINT, signal.SIGTERM, signal.SIGALRM):
    signal.signal(signum, interrupt)
signal.alarm(1800)
try:
    options = '-Dai.rapids.cudf.lib-native-dir=' + str(a.work / 'native-concat/lib')
    options += ' -Dcom.nvidia.rapids.lshf.library=' + str(library)
    run, result = launch_group(a.work, 'lshf-ablation-' + a.label, 0, [selected], {
        'spark.rapids.sql.reader.kvikio.numThreads': '32',
        'spark.rapids.sql.metrics.level': 'DEBUG',
        'spark.rapids.shuffle.compression.codec': 'lz4' if a.mode == 'lz4' else 'none',
        'spark.rapids.sql.lenc.shuffleEnabled': str(active).lower(),
        'spark.task.resource.gpu.amount': '0.25',
        'spark.executorEnv.LSHF_ABLATION_RAW': str(int(raw)),
        'spark.executorEnv.LSHF_ABLATION_SEPARATE_DECODE': str(int(separate)),
        'spark.rapids.sql.format.parquet.hybridScan.maxH2DPackSize': '32m',
        'spark.rapids.shuffle.ucx.bounceBuffers.size': '4m'},
        experimental_engine=a.work / 'artifacts/lshf',
        diagnostic_jvm_options=options)
    state.update(run=str(run), result=result)
    assert result['status'] == 'completed' and result['driver_exit_code'] == 0
    assert [(s['query'], s['iteration']) for s in result['samples']] == [(a.query,1),(a.query,2)]
    assert all(s['validation']['status'] == 'passed' for s in result['samples'])
    scratch = Path(read(a.work / 'evidence/deployment.json')['scratch_root'])
    proof = []
    for stderr in (scratch / run.name / 'suite').glob('worker-*/work/*/*/stderr'):
        content = stderr.read_text()
        if active:
            assert 'LSHF_ENCODE_FIRST' in content and 'LSHF_DECODE_FIRST' in content
            assert 'NATIVE_PROBE_RMM_SHARED' in content
            if a.mode != 'frozen':
                assert f'LSHF_ABLATION_ENCODE raw={int(raw)}' in content
                assert f'LSHF_ABLATION_DECODE separate={int(separate)}' in content
        else:
            assert 'LSHF_ENCODE_FIRST' not in content and 'LSHF_DECODE_FIRST' not in content
        proof.append({'path':str(stderr),'sha256':sha(stderr),
                      'counts':re.findall(r'LSHF_(?:COUNTS|ABLATION)[^\n]*', content)})
    assert len(proof) == 8
    state.update(status='completed', runtime_proof=proof)
except BaseException as error:
    state.update(status='failed', error=repr(error))
    raise
finally:
    signal.alarm(0)
    state['finished_unix_ns'] = time.time_ns()
    write(directory / 'state.json', state)

