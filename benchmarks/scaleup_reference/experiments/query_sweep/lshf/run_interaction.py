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
"""Cross retained SQL mechanisms with a frozen GPU shuffle codec implementation."""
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
from critical_path_variants import cases, controls
from run_screen import launch_group
from variants import Variant, original, followup_cases

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
p.add_argument('--thread-id', required=True)
p.add_argument('--query', type=int, choices=(5, 7), required=True)
p.add_argument('--mode', choices=('lz4', 'lshf'), required=True)
p.add_argument('--variant', choices=('original', 'selected', 'order_keys'), required=True)
p.add_argument('--label', required=True)
a = p.parse_args()
assert re.fullmatch('[A-Za-z0-9_-]+', a.label)
owner = read(a.work / 'evidence/owner.json')
assert owner['thread_id'] == a.thread_id == os.environ['CODEX_THREAD_ID']
assert not subprocess.check_output(['nvidia-smi', '--query-compute-apps=pid',
                                    '--format=csv,noheader'], text=True).strip()
assert Path('/proc/sys/vm/watermark_scale_factor').read_text().strip() == '10'
assert int(Path('/sys/kernel/mm/lru_gen/enabled').read_text().strip(), 0) == 7
assert (a.work / 'lshf-native/build.exit').read_text().strip() == '0'
assert (a.work / 'lshf-engine-build/build.exit').read_text().strip() == '0'
assert all('LSHF_ROUNDTRIP_PASSED cases=' in (a.work / 'lshf-native' /
           ('test-' + allocator + '.log')).read_text() for allocator in ('pool', 'async'))
base = controls()[a.query]
if a.variant == 'original':
    selected = Variant(a.query, 'baseline', original(a.query), 'Retained original SQL',
                       overrides=dict(base.overrides))
elif a.variant == 'selected':
    selected = base
    if a.query == 7:
        selected = replace(cases()[0], overrides={**base.overrides, **cases()[0].overrides})
else:
    assert a.query == 5
    selected = next(c for c in followup_cases() if c.query == 5 and
                    c.name == 'prefilter_lineitem_order_keys')
    selected = replace(selected, overrides=dict(base.overrides))
selected = replace(selected, overrides={**selected.overrides,
                   'spark.rapids.sql.join.hashTable.reuse': 'false'})
assert sha(a.work / 'artifacts/lshf/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar') == (
    '39d1afcb18301834131c86275b400f2106e42a02a0f959d7e78c8deceb79c9dc')
assert sha(a.work / 'lshf-native/liblshf.so') == (
    'e790d9590cff5b91d6c6979724ae97a4681c307321834c24c41bd90fae2fcc42')
directory = a.work / 'lshf-interactions' / a.label
directory.mkdir(parents=True, exist_ok=False)
library = a.work / 'lshf-native/liblshf.so'
state = {'status': 'running', 'owner': owner, 'query': a.query, 'mode': a.mode, 'variant': a.variant, 'case_name': selected.name,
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
    run, result = launch_group(a.work, 'lshf-interaction-' + a.label, 0, [selected], {
        'spark.rapids.sql.reader.kvikio.numThreads': '32',
        'spark.rapids.sql.metrics.level': 'DEBUG',
        'spark.rapids.shuffle.compression.codec': 'lz4' if a.mode.endswith('lz4') else 'none',
        'spark.rapids.sql.lenc.shuffleEnabled': str(a.mode == 'lshf').lower(),
        'spark.task.resource.gpu.amount': '0.25',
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
        if a.mode == 'lshf':
            assert 'LSHF_ENCODE_FIRST' in content and 'LSHF_DECODE_FIRST' in content
            assert 'NATIVE_PROBE_RMM_SHARED' in content
        else:
            assert 'LSHF_ENCODE_FIRST' not in content and 'LSHF_DECODE_FIRST' not in content
        proof.append({'path':str(stderr),'sha256':sha(stderr),
                      'counts':re.findall(r'LSHF_COUNTS[^\n]*', content)})
    assert len(proof) == 8
    state.update(status='completed', runtime_proof=proof)
except BaseException as error:
    state.update(status='failed', error=repr(error))
    raise
finally:
    signal.alarm(0)
    state['finished_unix_ns'] = time.time_ns()
    write(directory / 'state.json', state)

