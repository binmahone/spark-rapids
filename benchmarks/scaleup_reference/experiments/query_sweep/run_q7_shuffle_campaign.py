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
"""Compare the current uncompressed Q7 reference, LZ4, and bounded decode allocations."""
import argparse
from dataclasses import replace
import json
import os
from pathlib import Path
import re
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / 'scripts'))
from common import read, sha, write
from critical_path_variants import controls, cases
from run_screen import launch_group


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--thread-id', required=True)
    parser.add_argument('--label', required=True)
    parser.add_argument('--mode', choices=['none', 'lz4', 'arena'], required=True)
    parser.add_argument('--arena-bytes', type=int, default=64 * 1024 * 1024)
    parser.add_argument('--nvtx', action='store_true', help='Enable ranges for a separate diagnostic capture')
    parser.add_argument('--focused-nvtx', action='store_true')
    parser.add_argument('--stitch-copy', choices=('control', 'batch', 'kernel'))
    parser.add_argument('--stitch-artifacts', choices=('lz4-stitch-copy', 'lz4-stitch-copy-kernel'),
                        default='lz4-stitch-copy')
    args = parser.parse_args()
    assert re.fullmatch(r'[A-Za-z0-9_-]+', args.label)
    owner = read(args.work / 'evidence/owner.json')
    assert owner['thread_id'] == args.thread_id == os.environ['CODEX_THREAD_ID']
    assert (args.work / 'evidence/prepare.exit').read_text().strip() == '0'
    assert not subprocess.check_output(
        ['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader'], text=True).strip()
    assert Path('/proc/sys/vm/watermark_scale_factor').read_text().strip() == '10'
    assert int(Path('/sys/kernel/mm/lru_gen/enabled').read_text().strip(), 0) == 7
    probe = args.work / 'shuffle-decode-arena'
    manifest = read(probe / 'manifest.json')
    assert manifest['gpu_tests_passed'] and not manifest['source_dirty']
    agent = probe / 'shuffle-decode-arena.jar'
    assert sha(agent) == manifest['agent_sha256']
    directory = args.work / 'q7-shuffle' / args.label
    directory.mkdir(parents=True, exist_ok=False)
    q7 = cases()[0]
    selected = replace(q7, overrides={**controls()[7].overrides, **q7.overrides,
                                      'spark.rapids.sql.join.hashTable.reuse': 'false'})
    state = {'status': 'running', 'owner': owner, 'mode': args.mode,
             'agent': manifest, 'started_unix_ns': time.time_ns(), 'arena_bytes': args.arena_bytes,
             'diagnostic_nvtx': args.nvtx}
    write(directory / 'state.json', state)

    def interrupt(signum, frame):
        raise InterruptedError('Signal ' + str(signum))

    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(sig, interrupt)
    signal.alarm(1800)
    try:
        codec = 'none' if args.mode == 'none' else 'lz4'
        options = None if args.mode == 'none' else (
            '-javaagent:' + str(agent) + '=' + ('arena' if args.mode == 'arena' else 'control')
            + ',' + str(args.arena_bytes))
        if args.stitch_copy:
            assert args.mode in ('lz4', 'arena')
            stitch = args.work / args.stitch_artifacts
            stitch_manifest = read(stitch / 'manifest.json')
            assert stitch_manifest['gpu_tests_passed'] and stitch_manifest['noop_mutation_rejected']
            assert not stitch_manifest['source_dirty']
            if args.stitch_copy == 'kernel':
                assert stitch_manifest['kernel_tested']
            for name, digest in stitch_manifest['artifacts'].items():
                assert sha(stitch / name) == digest
            options = (options or '') + ' -javaagent:' + str(stitch / 'lz4-stitch-copy.jar')
            options += '=' + args.stitch_copy + ',' + str(stitch / 'liblz4_stitch_copy.so')
            state['stitch_copy'] = {'mode': args.stitch_copy, 'manifest': stitch_manifest}
        if args.focused_nvtx:
            assert args.nvtx
            focused = args.work / 'focused-nvtx'
            focused_manifest = read(focused / 'manifest.json')
            assert focused_manifest['tests_passed'] and not focused_manifest['source_dirty']
            assert sha(focused / 'focused-nvtx.jar') == focused_manifest['agent_sha256']
            options = (options or '') + ' -javaagent:' + str(focused / 'focused-nvtx.jar')
            state['focused_nvtx_agent'] = focused_manifest
        run, result = launch_group(args.work, 'q7-shuffle-' + args.label, 0, [selected], {
            'spark.rapids.sql.reader.kvikio.numThreads': '32',
            'spark.rapids.sql.metrics.level': 'DEBUG',
            'spark.rapids.shuffle.compression.codec': codec,
            'spark.task.resource.gpu.amount': '0.25',
            'spark.rapids.sql.format.parquet.hybridScan.maxH2DPackSize': '32m',
            'spark.rapids.shuffle.ucx.bounceBuffers.size': '4m'},
            experimental_engine=args.work / 'artifacts/decimal-null-copy',
            diagnostic_jvm_options=options, diagnostic_nvtx=args.nvtx)
        state.update(run=str(run), result=result)
        assert result['status'] == 'completed' and result['driver_exit_code'] == 0
        assert [(s['query'], s['iteration']) for s in result['samples']] == [(7, 1), (7, 2)]
        assert all(s['validation']['status'] == 'passed' for s in result['samples'])
        if args.mode != 'none':
            scratch = Path(read(args.work / 'evidence/deployment.json')['scratch_root'])
            proof = []
            expected = 'arena' if args.mode == 'arena' else 'control'
            for stderr in (scratch / run.name / 'suite').glob('worker-*/work/*/*/stderr'):
                content = stderr.read_text()
                assert 'SHUFFLE_DECODE_ARENA_TRANSFORM mode=' + expected + ' matched=true' in content
                executed = 'SHUFFLE_DECODE_ARENA_EXECUTED' in content
                assert executed == (args.mode == 'arena'), str(stderr)
                if args.mode == 'arena':
                    assert 'SHUFFLE_DECODE_ARENA_SHARED buffers=' in content, str(stderr)
                proof.append({'path': str(stderr), 'sha256': sha(stderr), 'executed': executed,
                              'counters': re.findall(r'SHUFFLE_DECODE_ARENA_COUNTS[^\n]*', content)})
            assert len(proof) == 8
            state['runtime_proof'] = proof
        if args.focused_nvtx:
            scratch = Path(read(args.work / 'evidence/deployment.json')['scratch_root'])
            focused_proof = []
            for stderr in (scratch / run.name / 'suite').glob('worker-*/work/*/*/stderr'):
                content = stderr.read_text()
                assert 'FOCUSED_NVTX_TRANSFORM class=ai/rapids/cudf/NvtxRange matched=true' in content
                assert 'FOCUSED_NVTX_SELECTED name=' in content
                focused_proof.append({'path': str(stderr), 'sha256': sha(stderr)})
            assert len(focused_proof) == 8
            state['focused_nvtx_runtime_proof'] = focused_proof
        if args.stitch_copy:
            scratch = Path(read(args.work / 'evidence/deployment.json')['scratch_root'])
            stitch_proof = []
            for stderr in (scratch / run.name / 'suite').glob('worker-*/work/*/*/stderr'):
                content = stderr.read_text()
                assert 'STITCH_COPY_TRANSFORM matched=true' in content
                assert 'STITCH_COPY_EXECUTED mode=' + args.stitch_copy + ' copies=' in content
                assert ('STITCH_BATCH_API_SUBMITTED copies=' in content) == (args.stitch_copy == 'batch')
                assert ('STITCH_KERNEL_SUBMITTED copies=' in content) == (args.stitch_copy == 'kernel')
                stitch_proof.append({'path': str(stderr), 'sha256': sha(stderr)})
            assert len(stitch_proof) == 8
            state['stitch_copy_runtime_proof'] = stitch_proof
        state['status'] = 'completed'
    except BaseException as error:
        state.update(status='failed', error=repr(error))
        raise
    finally:
        signal.alarm(0)
        state['finished_unix_ns'] = time.time_ns()
        write(directory / 'state.json', state)
        print(json.dumps({k: state[k] for k in ('status', 'mode')}, indent=2), flush=True)


if __name__ == '__main__':
    main()
