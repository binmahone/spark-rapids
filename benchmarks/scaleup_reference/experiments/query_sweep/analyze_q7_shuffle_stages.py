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
"""Retain second-action stage intervals separately from summed task durations."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import statistics


def analyze(work, label):
    state = json.loads((work / 'q7-shuffle' / label / 'state.json').read_text())
    assert state['status'] == 'completed'
    app = Path(state['run']) / 'applications/suite'
    profile = json.loads((app / 'profile.json').read_text())
    roots, executions, stages = defaultdict(set), {}, {}
    tasks = defaultdict(list)
    submitted = set()
    events = Path(profile['spark.eventLog.dir'].removeprefix('file://'))
    for path in sorted(events.iterdir()):
        if not path.is_file() or path.name.startswith('.'):
            continue
        assert not path.name.endswith('.inprogress')
        for line in path.open():
            event = json.loads(line)
            kind = event['Event']
            if kind.endswith('SparkListenerSQLExecutionStart'):
                executions[str(event['executionId'])] = event
            elif kind == 'SparkListenerJobStart':
                root = (event.get('Properties') or {}).get('spark.sql.execution.root.id')
                if root is not None:
                    for stage in event['Stage IDs']:
                        roots[stage].add(str(root))
            elif kind == 'SparkListenerStageSubmitted':
                submitted.add(event['Stage Info']['Stage ID'])
            elif kind == 'SparkListenerStageCompleted':
                info = event['Stage Info']
                assert info['Stage Attempt ID'] == 0, 'Stage retries need explicit attribution'
                stages[info['Stage ID']] = info
            elif kind == 'SparkListenerTaskEnd':
                assert event['Task End Reason']['Reason'] == 'Success', 'Task retry or failure'
                tasks[event['Stage ID']].append(event)
    root, execution = next((key, value) for key, value in executions.items()
                           if value.get('description') == 'q7-iteration2')
    rows = []
    unsubmitted = []
    for stage, owners in sorted(roots.items()):
        if root not in owners:
            continue
        assert owners == {root}, 'A stage belongs to multiple root executions'
        if stage not in stages:
            assert stage not in submitted and not tasks[stage], 'An executing stage did not finish'
            unsubmitted.append(stage)
            continue
        info = stages[stage]
        attempts = tasks[stage]
        durations = [(t['Task Info']['Finish Time'] - t['Task Info']['Launch Time']) / 1000
                     for t in attempts]
        assert len(attempts) == info['Number of Tasks']
        metric = [t['Task Metrics'] for t in attempts]
        rows.append({'stage_id': stage, 'parents': info['Parent IDs'], 'tasks': len(attempts),
                     'start_after_sql_start_seconds':
                         (info['Submission Time'] - execution['time']) / 1000,
                     'stage_wall_seconds': (info['Completion Time'] - info['Submission Time']) / 1000,
                     'first_task_after_sql_start_seconds':
                         (min(t['Task Info']['Launch Time'] for t in attempts) - execution['time']) / 1000,
                     'last_task_after_sql_start_seconds':
                         (max(t['Task Info']['Finish Time'] for t in attempts) - execution['time']) / 1000,
                     'task_duration_seconds': {'median': statistics.median(durations),
                                               'max': max(durations), 'sum': sum(durations)},
                     'executor_cpu_seconds_sum': sum(m.get('Executor CPU Time', 0) for m in metric) / 1e9,
                     'input_bytes': sum(m.get('Input Metrics', {}).get('Bytes Read', 0) for m in metric),
                     'shuffle_write_bytes': sum(m.get('Shuffle Write Metrics', {}).get(
                         'Shuffle Bytes Written', 0) for m in metric),
                     'shuffle_read_bytes': sum(m.get('Shuffle Read Metrics', {}).get(
                         'Remote Bytes Read', 0) + m.get('Shuffle Read Metrics', {}).get(
                         'Local Bytes Read', 0) for m in metric)})
    assert rows
    return {'label': label, 'mode': state['mode'], 'stitch_copy': state.get('stitch_copy', {}).get('mode'),
            'stages': rows, 'job_listed_but_unsubmitted_stage_ids': unsubmitted}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--round', choices=('stitch', 'kernel'), default='stitch')
    args = parser.parse_args()
    labels = ('D0', 'E0', 'F0', 'F1', 'E1', 'D1') if args.round == 'stitch' else ('G0', 'H0', 'I0', 'I1', 'H1', 'G1')
    result = {'runs': [analyze(args.work, label) for label in labels],
              'limits': ['Independent stage intervals overlap and must not be added as a query pie.',
                         'Task duration and CPU time sums include parallel tasks.',
                         'Stage input bytes do not measure physical storage reads or page-cache misses.']}
    (args.work / ('q7-shuffle/stage-comparison-' + args.round + '.json')).write_text(json.dumps(result, indent=2) + '\n')
    for run in result['runs']:
        print(run['label'], [(s['stage_id'], s['stage_wall_seconds'], s['input_bytes'],
                              s['shuffle_write_bytes']) for s in run['stages']])


if __name__ == '__main__':
    main()
