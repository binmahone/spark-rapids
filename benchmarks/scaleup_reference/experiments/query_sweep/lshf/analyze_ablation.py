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
"""Measure native compression and decode-fusion effects on identical retained plans."""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import re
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
            launches = sorted((t['Task Info']['Launch Time']-event['time'])/1000 for t in ts)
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
                'first_task_start_s':launches[0],
                'median_task_start_s':statistics.median(launches),
                'p90_task_start_s':launches[min(len(launches)-1, int(len(launches)*0.9))],
                'last_task_start_s':launches[-1],
                'cumulative_task_duration_s':sum(durations),
                'gpu_metrics':dict(gpu),
                'last_tasks':sorted(tails,key=lambda t:t['finish_s'],reverse=True)[:8],
                'input_bytes':sum(m.get('Input Metrics',{}).get('Bytes Read',0) for m in metrics),
                'write_bytes':sum(m.get('Shuffle Write Metrics',{}).get('Shuffle Bytes Written',0) for m in metrics)})
        result[str(iteration)] = rows
    return result


p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
p.add_argument('--partial', action='store_true')
p.add_argument('--diagnostic-case', action='append', default=[],
               help='Retain a documented failed-task application outside clean timing statistics')
a = p.parse_args()
area = a.work / 'lshf-ablation'
diagnostic_cases = set(a.diagnostic_case)
task_end_audit = read(area/'task-end-audit.json') if diagnostic_cases else []
assert diagnostic_cases == {item['label'] for item in task_end_audit}
states = [(path, read(path)) for path in sorted(area.glob('q*-*/state.json'))]
assert diagnostic_cases <= {path.parent.name for path, _ in states}
if not a.partial:
    assert (area/'campaign.exit').read_text().strip() == '0'
    assert len(states) == 26 and all(s['status']=='completed' for _,s in states)
rows = []
stage_rows = []
plans = defaultdict(set)
sqls = defaultdict(set)
profiles = defaultdict(list)
common_profiles = defaultdict(list)
for path, state in states:
    if state['status'] != 'completed':
        continue
    query = state['query']
    key = (query,state['variant'])
    run = Path(state['run'])
    app = run/'applications/suite'
    profile = read(app/'profile.json')
    events = Path(profile['spark.eventLog.dir'].removeprefix('file://'))
    tasks, finished, windows = task_metrics(events)
    assert finished == {f'q{query}-iteration1',f'q{query}-iteration2'}
    assert profile.pop('spark.rapids.sql.lenc.shuffleEnabled') == str(state['mode'] not in ('none','lz4')).lower()
    assert profile.pop('spark.rapids.shuffle.compression.codec') == ('lz4' if state['mode']=='lz4' else 'none')
    assert profile.pop('spark.executorEnv.LSHF_ABLATION_RAW') == str(int(state['raw']))
    assert profile.pop('spark.executorEnv.LSHF_ABLATION_SEPARATE_DECODE') == str(int(state['separate']))
    profile = {k:re.sub(r'-Dcom.nvidia.rapids.lshf.library=\S+',
                       '-Dcom.nvidia.rapids.lshf.library=<native>',v.replace(run.name,'<run>'))
               for k,v in profile.items()}
    profiles[key].append(profile)
    common = dict(profile)
    for setting in ('spark.rapids.sql.optimizer.joinGraphReorder.enabled',
                    'spark.rapids.sql.optimizer.joinReorder.enabled'):
        common.pop(setting,None)
    common_profiles[query].append(common)
    diagnostic = path.parent.name in diagnostic_cases
    stage_rows.append({'label':path.parent.name,'query':query,'variant':state['variant'],
                       'mode':state['mode'],
                       'clean_performance_sample':not diagnostic,
                       'task_failures':[item for item in task_end_audit
                                        if item['label']==path.parent.name],
                       'iterations':{} if diagnostic else stages(events,query)})
    for sample in state['result']['samples']:
        assert sample['validation']['status']=='passed'
        plan = (app/f'q{query}-iteration{sample["iteration"]}.executed.txt').read_text()
        plans[key].add(hashlib.sha256(normalized_plan(plan).encode()).hexdigest())
        sqls[key].add(sample['sql_sha256'])
        operators = defaultdict(Counter)
        for node in sample['plan_metrics']:
            operators[node['node']].update(node['metrics'])
        def total(node,key):
            return operators[node].get(key,0)
        row = {'label':path.parent.name,'query':query,'variant':state['variant'],
            'mode':state['mode'],'iteration':sample['iteration'],
            'clean_performance_sample':not diagnostic,
            'query_s':sample['sql_seconds'],'cleanup_s':sample['cleanup_seconds'],
            'total_s':sample['sql_plus_cleanup_seconds'],
            'partition_task_s':total('GpuColumnarExchange','opTimeNewShuffleWrite_exSemWait')/1e9,
            'coalesce_task_s':total('GpuCoalesceBatches','opTimeNew_exSemWait')/1e9,
            'read_task_s':total('GpuColumnarExchange','opTimeNewShuffleRead_exSemWait')/1e9,
            'shuffle_bytes':total('GpuColumnarExchange','shuffleBytesWritten'),
            'operators':{k:dict(v) for k,v in operators.items()},
            'reader_metrics':sample['reader_metrics'],
            'task_metrics':dict(tasks[f'q{query}-iteration{sample["iteration"]}']),
            'sql_execution_window':windows[f'q{query}-iteration{sample["iteration"]}'],
            'joins':[l.strip() for l in plan.splitlines() if 'Join' in l],
            'scans':[l.strip() for l in plan.splitlines() if 'Scan' in l]}
        rows.append(row)
for key in plans:
    assert len(plans[key])==len(sqls[key])==1,(key,plans[key],sqls[key])
    assert all(p==profiles[key][0] for p in profiles[key]), ('codec profile mismatch',key)
for query, values in common_profiles.items():
    assert all(v==values[0] for v in values), ('treatment profile mismatch',query)
summary = {}
for query,variant in sorted(plans):
    for mode in ('lz4','none','raw_separate','raw_fused','encoded_separate','full','frozen'):
        values = [r for r in rows if (r['query'],r['variant'],r['mode'],r['iteration']) ==
                  (query,variant,mode,2) and r['clean_performance_sample']]
        if not values:
            continue
        entry = {'observations':len(values),
                 'query_samples_s':[r['query_s'] for r in values]}
        for metric in ('query_s','total_s','partition_task_s','coalesce_task_s','read_task_s','shuffle_bytes'):
            entry[metric+'_mean'] = statistics.mean(r[metric] for r in values)
        for metric in ('input_bytes','native_host_read_bytes','native_scan_splits'):
            counts = {r['task_metrics'][metric] for r in values}
            assert len(counts)==1,(query,variant,mode,metric,counts)
            entry[metric] = counts.pop()
        summary[f'q{query}/{variant}/{mode}'] = entry
effects = {}
for query,variant in sorted(plans):
    values = {mode:summary[f'q{query}/{variant}/{mode}']['query_s_mean'] for mode in
              ('lz4','none','raw_separate','raw_fused','encoded_separate','full','frozen')
              if f'q{query}/{variant}/{mode}' in summary}
    if len(values) != 7:
        continue
    effects[str(query)] = {
        'lz4_to_full_net_s':values['lz4']-values['full'],
        'compression_benefit_with_fused_decode_s':values['raw_fused']-values['full'],
        'compression_benefit_with_separate_decode_s':values['raw_separate']-values['encoded_separate'],
        'fusion_benefit_with_compressed_payloads_s':values['encoded_separate']-values['full'],
        'fusion_benefit_with_raw_payloads_s':values['raw_separate']-values['raw_fused'],
        'interaction_s':values['raw_separate']-values['encoded_separate']-values['raw_fused']+values['full'],
        'legacy_lz4_to_none_s':values['lz4']-values['none'],
        'legacy_none_to_raw_separate_unattributed_path_difference_s':values['none']-values['raw_separate'],
        'frozen_to_full_control_s':values['frozen']-values['full']}
result = {'complete':not a.partial,'rows':rows,'stages':stage_rows,
    'diagnostic_cases':sorted(diagnostic_cases),
    'task_end_audit':task_end_audit,
    'clean_actions':sum(r['clean_performance_sample'] for r in rows),
    'second_action_summary':summary,'conditional_effects':effects,
    'plan_sha256':{f'q{q}/{v}':list(h)[0] for (q,v),h in plans.items()},
    'sql_sha256':{f'q{q}/{v}':list(h)[0] for (q,v),h in sqls.items()},
    'configuration_parity_except_ablation_controls':True,
    'limits':['Compression benefit includes encoding, transport, decode, and memory-pressure changes.',
              'Explicit diagnostic applications retain raw results but are excluded from clean timing means and stage comparisons.',
              'Separate decode keeps the same input staging and header transfer, but materializes each frame before concatenation.',
              'Legacy-none versus raw-separate changes multiple format and materialization details; it does not isolate contiguousSplit.',
              'Conditional effects can interact and are not unique additive percentages.',
              'Cumulative operator times and overlapping stages are not query-time pie slices.',
              'Frozen native control is one application per query; other modes have two.',
              'Missing GPU spill counters are unknown, not zero.']}
target = area/('comparison-partial.json' if a.partial else 'comparison.json')
target.write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({'summary':summary,'effects':effects},indent=2))
