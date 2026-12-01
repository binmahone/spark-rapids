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
"""Compare retained Q7 trials only after SQL, plan, configuration and result parity checks."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import statistics
from analyze_sweep import task_metrics


def read(path):
    return json.loads(path.read_text())


def normalized_plan(text):
    text = re.sub(r'#\d+', '#id', text)
    text = re.sub(r'plan_id=\d+', 'plan_id=id', text)
    text = re.sub(r'\[id=\d+\]', '[id=id]', text)
    text = re.sub(r'(com\.nvidia\.spark\.rapids\.OutOfCoreSort\$)@[0-9a-f]+', r'\1@identity', text)
    return text


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--round', choices=('initial', 'confirmation', 'stitch', 'kernel'), default='initial')
    args = parser.parse_args()
    profiles, plans, sql, rows = [], set(), set(), []
    labels = {'initial': ('A0', 'B0', 'C0', 'C1', 'B1', 'A1'),
              'confirmation': ('A2', 'B2', 'C2', 'C3', 'B3', 'A3'),
              'stitch': ('D0', 'E0', 'F0', 'F1', 'E1', 'D1'),
              'kernel': ('G0', 'H0', 'I0', 'I1', 'H1', 'G1')}[args.round]
    for label in labels:
        state = read(args.work / 'q7-shuffle' / label / 'state.json')
        assert state['status'] == 'completed'
        mode = state['mode']
        if args.round in ('stitch', 'kernel') and mode != 'none':
            assert mode == 'lz4'
            assert len(state['stitch_copy_runtime_proof']) == 8
            mode += '-' + state['stitch_copy']['mode']
        run = Path(state['run'])
        app = run / 'applications/suite'
        result = read(app / 'result.json')
        profile = read(app / 'profile.json')
        tasks, finished, windows = task_metrics(Path(profile['spark.eventLog.dir'].removeprefix('file://')))
        assert finished == {'q7-iteration1', 'q7-iteration2'}
        codec = profile.pop('spark.rapids.shuffle.compression.codec')
        assert codec == ('none' if state['mode'] == 'none' else 'lz4')
        for key in ['spark.driver.extraJavaOptions', 'spark.executor.extraJavaOptions']:
            profile[key] = re.sub(r' -javaagent:\S+', '', profile[key])
        profile = {k: v.replace(run.name, '<run>') for k, v in profile.items()}
        profiles.append(profile)
        for sample in result['samples']:
            assert sample['validation']['status'] == 'passed'
            plan = normalized_plan((app / f'q7-iteration{sample["iteration"]}.executed.txt').read_text())
            plans.add(hashlib.sha256(plan.encode()).hexdigest())
            sql.add(sample['sql_sha256'])
            metrics = sample['plan_metrics']

            def total(node, key):
                return sum(n['metrics'].get(key, 0) for n in metrics if n['node'] == node)

            rows.append({'label': label, 'mode': mode, 'iteration': sample['iteration'],
                         'sql_seconds': sample['sql_seconds'],
                         'cleanup_seconds': sample['cleanup_seconds'],
                         'sql_plus_cleanup_seconds': sample['sql_plus_cleanup_seconds'],
                         'partition_task_seconds': total('GpuColumnarExchange', 'opTimeNewShuffleWrite_exSemWait') / 1e9,
                         'coalesce_task_seconds': total('GpuCoalesceBatches', 'opTimeNew_exSemWait') / 1e9,
                         'concat_task_seconds': total('GpuCoalesceBatches', 'concatTime_exSemWait') / 1e9,
                         'shuffle_read_task_seconds': total('GpuColumnarExchange', 'opTimeNewShuffleRead_exSemWait') / 1e9,
                         'shuffle_bytes': total('GpuColumnarExchange', 'shuffleBytesWritten'),
                         'coalesce_input_batches': total('GpuCoalesceBatches', 'numInputBatches'),
                         'reader_metrics': sample['reader_metrics'],
                         'validation': sample['validation'],
                         'task_metrics': dict(tasks[f'q7-iteration{sample["iteration"]}'])})
    assert len(sql) == 1, 'SQL differs'
    assert len(plans) == 1, 'Normalized physical plans differ'
    assert all(p == profiles[0] for p in profiles), 'Uncontrolled configuration difference'
    means = {}
    modes = ('none', 'lz4', 'arena')
    if args.round in ('stitch', 'kernel'):
        modes = ('none', 'lz4-control', 'lz4-' + ('batch' if args.round == 'stitch' else 'kernel'))
    for mode in modes:
        values = [r for r in rows if r['mode'] == mode and r['iteration'] == 2]
        assert len(values) == 2
        means[mode] = {key: statistics.mean(r[key] for r in values) for key in
                       ('sql_seconds', 'sql_plus_cleanup_seconds', 'partition_task_seconds',
                        'coalesce_task_seconds', 'concat_task_seconds')}
    output = {'rows': rows, 'second_action_means': means,
              'sql_sha256': list(sql), 'normalized_plan_sha256': list(plans),
              'effective_configuration_parity': True,
              'limits': ['Task-time sums are not query wall time or GPU kernel time.',
                         'Missing GPU spill accumulator keys are unknown, not measured zeros.',
                         'Page-cache state is not forcibly reset; preserve both chronological controls.',
                         'Means are computed from two observations, not a population-level guarantee.',
                         'Compare candidate against both original LZ4 and the uncompressed reference.']}
    name = 'comparison.json' if args.round == 'initial' else 'comparison-' + args.round + '.json'
    path = args.work / 'q7-shuffle' / name
    path.write_text(json.dumps(output, indent=2) + '\n')
    print(json.dumps(means, indent=2))


if __name__ == '__main__':
    main()
