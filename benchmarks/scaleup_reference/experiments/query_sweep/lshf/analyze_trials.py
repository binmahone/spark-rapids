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
"""Compare query and cumulative operator time only after configuration and plan checks."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import statistics
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent))
from analyze_q7_shuffle_campaign import normalized_plan
from analyze_sweep import gpu_accumulator, task_metrics

def read(path):
    return json.loads(path.read_text())

def stages(events, query):
    execution = {}
    owners = defaultdict(set)
    info = {}
    attempts = defaultdict(list)
    for path in events.iterdir():
        if not path.is_file() or path.name.startswith('.'):
            continue
        assert not path.name.endswith('.inprogress')
        for line in path.open():
            event = json.loads(line)
            kind = event['Event']
            if kind.endswith('SparkListenerSQLExecutionStart'):
                execution[str(event['executionId'])] = event
            elif kind == 'SparkListenerJobStart':
                owner = (event.get('Properties') or {}).get('spark.sql.execution.root.id')
                if owner is not None:
                    for stage in event['Stage IDs']:
                        owners[stage].add(str(owner))
            elif kind == 'SparkListenerStageCompleted':
                stage = event['Stage Info']
                assert stage['Stage Attempt ID'] == 0
                info[stage['Stage ID']] = stage
            elif kind == 'SparkListenerTaskEnd':
                assert event['Task End Reason']['Reason'] == 'Success'
                attempts[event['Stage ID']].append(event)
    result = {}
    for iteration in (1, 2):
        owner, event = next((key, e) for key, e in execution.items()
                           if e.get('description') == f'q{query}-iteration{iteration}')
        rows = []
        for stage, roots in sorted(owners.items()):
            if owner not in roots or stage not in info:
                continue
            s = info[stage]
            ts = attempts[stage]
            assert len(ts) == s['Number of Tasks']
            durations = [(t['Task Info']['Finish Time'] - t['Task Info']['Launch Time'])/1000 for t in ts]
            metrics = [t['Task Metrics'] for t in ts]
            gpu = Counter()
            tails = []
            for t in ts:
                counters = Counter()
                for accumulator in t['Task Info'].get('Accumulables', []):
                    if 'Update' in accumulator:
                        parsed = gpu_accumulator(accumulator.get('Name'), accumulator['Update'])
                        if parsed:
                            counters[parsed[0]] += parsed[1]
                gpu.update(counters)
                info_task = t['Task Info']
                tails.append({'task':info_task['Index'], 'executor':info_task['Executor ID'],
                    'start_s':(info_task['Launch Time']-event['time'])/1000,
                    'finish_s':(info_task['Finish Time']-event['time'])/1000,
                    'duration_s':(info_task['Finish Time']-info_task['Launch Time'])/1000,
                    'gpu_metrics':dict(counters),
                    'memory_spilled_bytes':t['Task Metrics'].get('Memory Bytes Spilled',0)})
            rows.append({'stage':stage, 'parents':s['Parent IDs'], 'tasks':len(ts),
                'start_s':(s['Submission Time']-event['time'])/1000,
                'wall_s':(s['Completion Time']-s['Submission Time'])/1000,
                'last_task_finish_s':(max(t['Task Info']['Finish Time'] for t in ts)-event['time'])/1000,
                'median_task_s':statistics.median(durations), 'max_task_s':max(durations),
                'gpu_metrics':dict(gpu),
                'last_tasks':sorted(tails,key=lambda t:t['finish_s'],reverse=True)[:8],
                'input_bytes':sum(m.get('Input Metrics',{}).get('Bytes Read',0) for m in metrics),
                'write_bytes':sum(m.get('Shuffle Write Metrics',{}).get('Shuffle Bytes Written',0) for m in metrics)})
        result[str(iteration)] = rows
    return result

p = argparse.ArgumentParser()
p.add_argument('--work', type=Path, required=True)
p.add_argument('--query', type=int, required=True)
a = p.parse_args()
rows = []
profiles = []
plans = set()
sqls = set()
stage_rows = []
for path in sorted((a.work / 'lshf-trials').glob(f'q{a.query}-*/state.json')):
    state = read(path)
    assert state['status'] == 'completed', str(path)
    run = Path(state['run'])
    app = run / 'applications/suite'
    profile = read(app / 'profile.json')
    events = Path(profile['spark.eventLog.dir'].removeprefix('file://'))
    tasks, finished, windows = task_metrics(events)
    assert finished == {f'q{a.query}-iteration1', f'q{a.query}-iteration2'}
    assert profile.pop('spark.rapids.sql.lenc.shuffleEnabled') == str(state['mode']=='lshf').lower()
    assert profile.pop('spark.rapids.shuffle.compression.codec') == (
        'lz4' if state['mode'].endswith('lz4') else 'none')
    profile = {k:v.replace(run.name,'<run>').replace('/artifacts/decimal-null-copy/',
               '/artifacts/<engine>/').replace('/artifacts/lshf/','/artifacts/<engine>/')
               for k,v in profile.items()}
    profiles.append(profile)
    stage_rows.append({'label':path.parent.name, 'mode':state['mode'], 'iterations':stages(events,a.query)})
    for sample in state['result']['samples']:
        assert sample['validation']['status']=='passed'
        plan = (app / f'q{a.query}-iteration{sample["iteration"]}.executed.txt').read_text()
        plans.add(hashlib.sha256(normalized_plan(plan).encode()).hexdigest())
        sqls.add(sample['sql_sha256'])
        def total(node, key):
            return sum(n['metrics'].get(key,0) for n in sample['plan_metrics'] if n['node']==node)
        row = {'label':path.parent.name, 'mode':state['mode'], 'iteration':sample['iteration'],
            'query_s':sample['sql_seconds'], 'cleanup_s':sample['cleanup_seconds'],
            'total_s':sample['sql_plus_cleanup_seconds'],
            'partition_task_s':total('GpuColumnarExchange','opTimeNewShuffleWrite_exSemWait')/1e9,
            'coalesce_task_s':total('GpuCoalesceBatches','opTimeNew_exSemWait')/1e9,
            'concat_task_s':total('GpuCoalesceBatches','concatTime_exSemWait')/1e9,
            'read_task_s':total('GpuColumnarExchange','opTimeNewShuffleRead_exSemWait')/1e9,
            'shuffle_bytes':total('GpuColumnarExchange','shuffleBytesWritten'),
            'input_batches':total('GpuCoalesceBatches','numInputBatches'),
            'reader_metrics':sample['reader_metrics'],
            'task_metrics':dict(tasks[f'q{a.query}-iteration{sample["iteration"]}'])}
        rows.append(row)
assert len(sqls)==1 and len(plans)==1
assert all(p==profiles[0] for p in profiles), 'Uncontrolled configuration difference'
summary = {}
for mode in ('frozen','none','lshf','lz4','frozen-lz4'):
    values = [r for r in rows if r['mode']==mode and r['iteration']==2]
    if values:
        summary[mode] = {k:statistics.mean(v[k] for v in values) for k in
            ('query_s','total_s','partition_task_s','coalesce_task_s','read_task_s','shuffle_bytes')}
        summary[mode]['observations'] = len(values)
        summary[mode]['query_range_s'] = [min(v['query_s'] for v in values),max(v['query_s'] for v in values)]
result = {'rows':rows,'second_action_summary':summary,'stages':stage_rows,
          'sql_sha256':list(sqls),'plan_sha256':list(plans),'configuration_parity':True,
          'limits':['Cumulative operator time is not query wall time.',
                    'Stage intervals overlap; do not add them as a query pie.',
                    'Small sample ranges do not establish a variance reduction.',
                    'Missing GPU spill counters are unknown, not zero.']}
(a.work/'lshf-trials'/f'q{a.query}-comparison.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps(summary,indent=2))
