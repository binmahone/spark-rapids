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
"""Compare scan staging and UCX transfer granularity with frozen SQL and engine."""
import argparse
import json
from dataclasses import replace
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parents[1] / 'scripts'))
from common import read, write
from critical_path_variants import controls, cases
from run_screen import launch_group
from variants import ORDER
import services


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--thread-id', required=True)
    parser.add_argument('--phase', choices=('A0', 'B1', 'B2', 'A3', 'full-B1', 'full-A2'), required=True)
    parser.add_argument('--family', choices=('scan-pack', 'scan-split', 'shuffle-buffer', 'shuffle-wait'), required=True)
    parser.add_argument('--queries')
    args = parser.parse_args()
    work = args.work
    owner = read(work / 'evidence/owner.json')
    assert owner['thread_id'] == args.thread_id
    assert (work / 'evidence/prepare.exit').read_text().strip() == '0'
    build_record = work / 'evidence/shuffle-wait-build-service.json'
    if build_record.exists():
        assert not any(services.group_members(r) for r in read(build_record)), 'Build must finish before measurement'
    assert not subprocess.check_output(['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader'], text=True).strip()
    assert Path('/proc/sys/vm/watermark_scale_factor').read_text().strip() == '10'
    assert int(Path('/sys/kernel/mm/lru_gen/enabled').read_text().strip(), 0) == 7
    token = args.family + '-' + args.phase
    directory = work / 'data-path' / token
    directory.mkdir(parents=True, exist_ok=False)
    write(directory / 'controller.json', {'pid': os.getpid(), 'owner_uid': os.getuid(),
                                         'start_time': services.start_time(os.getpid())})
    queries = list(ORDER) if args.phase.startswith('full') else [int(q) for q in
        (args.queries or ('8,20' if args.family.startswith('scan-') else '18,5,10')).split(',')]
    assert queries and len(set(queries)) == len(queries) and set(queries) <= set(ORDER)
    selected = controls()
    for q in queries:
        selected[q] = replace(selected[q], overrides={**selected[q].overrides,
            'spark.rapids.sql.join.hashTable.reuse': 'false'})
    if 7 in queries:
        q7 = cases()[0]
        selected[7] = replace(q7, overrides={**selected[7].overrides, **q7.overrides})
    candidate = 'B' in args.phase
    engine = work / 'artifacts' / ('shuffle-wait' if candidate and args.family == 'shuffle-wait' else 'decimal-null-copy')
    if args.family == 'shuffle-wait':
        assert (work / 'shuffle-wait-build/build.exit').read_text().strip() == '0'
    slots = 4
    overrides = {
        'spark.rapids.sql.format.parquet.hybridScan.maxH2DPackSize': '32m',
        'spark.rapids.shuffle.ucx.bounceBuffers.size': '4m'}
    changed_key = ('spark.rapids.sql.format.parquet.hybridScan.maxH2DPackSize'
                   if args.family == 'scan-pack' else 'spark.rapids.shuffle.ucx.bounceBuffers.size')
    if args.family == 'shuffle-wait':
        changed_key = None
    elif args.family == 'scan-split':
        changed_key = 'spark.sql.files.maxPartitionBytes'
        overrides[changed_key] = '1g' if candidate else '2g'
        for q in queries:
            selected[q] = replace(selected[q], overrides={**selected[q].overrides,
                changed_key: overrides[changed_key]})
    elif candidate:
        overrides[changed_key] = '128m' if args.family == 'scan-pack' else '16m'
    state = {'status': 'running', 'owner': owner, 'candidate': candidate, 'slots_per_executor': slots, 'queries': queries,
             'family': args.family, 'changed_key': changed_key, 'overrides': overrides,
             'source_revision': subprocess.check_output(['git', '-C', str(HERE), 'rev-parse', 'HEAD'], text=True).strip(),
             'start_unix_ns': time.time_ns(), 'observers': [],
             'classification': 'Single-variable data path experiment; identical SQL, task slots and dynamic GPU admission; no compression; 32 native read threads',
             'gate': 'Worst candidate second-action SQL must beat best control by 3%, with no SQL+cleanup regression; full suite required for total score'}
    write(directory / 'state.json', state)
    def interrupt(signum, frame):
        raise InterruptedError('Signal ' + str(signum))
    for sig in (signal.SIGTERM, signal.SIGINT, signal.SIGALRM):
        signal.signal(sig, interrupt)
    signal.alarm(3600 if args.phase.startswith('full') else 900)
    children = []
    try:
        commands = {
            'host': [str(HERE.parent / 'runtime_prefilter/monitor_host.py'), '--work', str(work), '--output', str(directory / 'host.jsonl')],
            'vm': [str(HERE / 'monitor_vm.py'), '--work', str(work), '--thread-id', args.thread_id,
                   '--controller', str(directory / 'controller.json'), '--output', str(directory / 'vm.jsonl')],
            'pool': [str(HERE / 'monitor_read_pool.py'), '--work', str(work), '--output', str(directory / 'pool.jsonl')]}
        for name, command in commands.items():
            log = (directory / (name + '.log')).open('x')
            child = subprocess.Popen([sys.executable, *command], stdout=log, stderr=subprocess.STDOUT)
            record = {'name': name, 'pid': child.pid, 'start_time': services.start_time(child.pid)}
            children.append((child, log, record))
            state['observers'].append(record)
        write(directory / 'state.json', state)
        run, result = launch_group(work, 'data-path-' + token, 0,
            [selected[q] for q in queries], {'spark.rapids.sql.reader.kvikio.numThreads': '32',
                                           'spark.rapids.sql.metrics.level': 'DEBUG',
                                           'spark.rapids.shuffle.compression.codec': 'none',
                                           'spark.task.resource.gpu.amount': str(1.0 / slots),
                                           **overrides},
            runtime_hash_reuse_queries=[9] if 9 in queries else None, experimental_engine=engine)
        state.update(run=str(run), result=result)
        assert result['status'] == 'completed' and result['driver_exit_code'] == 0
        assert len(result['samples']) == 2 * len(queries)
        assert len(result['gpu_assignments']) == 8 * slots
        assert all(s['validation']['status'] == 'passed' for s in result['samples'])
        pools = {}
        for line in (directory / 'pool.jsonl').open():
            for executor in json.loads(line)['executors']:
                pools.setdefault(str(executor['pid']), set()).update(executor['thread_names'])
        assert len(pools) == 8 and all(names == {'kvikio-' + str(i) for i in range(32)}
                                     for names in pools.values())
        state['native_threads'] = {pid: sorted(names) for pid, names in pools.items()}
        assert all(child.poll() is None for child, _, _ in children)
        state['status'] = 'completed'
    except BaseException as error:
        state.update(status='failed', error=repr(error))
        raise
    finally:
        signal.alarm(0)
        for child, log, record in children:
            if child.poll() is None:
                child.terminate()
            record['exit_code'] = child.wait(timeout=30)
            if record['exit_code'] != 0:
                state['status'] = 'failed'
            log.close()
        state['end_unix_ns'] = time.time_ns()
        write(directory / 'state.json', state)


if __name__ == '__main__':
    main()
