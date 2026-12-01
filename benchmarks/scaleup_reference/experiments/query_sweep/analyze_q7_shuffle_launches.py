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
"""Attribute Q7 kernel launches using process, CUDA correlation ID and NVTX containment."""

import bisect, collections, heapq, json, pathlib, sqlite3, sys
import argparse
p = argparse.ArgumentParser(description="Attribute Q7 CUDA kernels to their enclosing launch ranges")
p.add_argument('--trace', type=pathlib.Path, required=True)
a = p.parse_args()
trace = a.trace
assert (trace / 'exit').read_text().strip() == '0'
analysis = json.loads((trace / 'timeline-analysis.json').read_text())
window = analysis['windows'][1]
origin = analysis['trace_epoch_ns']
start, end = [window[k] * 1000000 - origin for k in ('start_ms', 'end_ms')]
db = sqlite3.connect('file:' + str(trace / 'q7.sqlite') + '?mode=ro', uri=True)
names = dict(db.execute('select id,value from StringIds'))
kernels = []
for row in db.execute('select start,end,globalPid,correlationId,shortName,demangledName '
                      'from CUPTI_ACTIVITY_KIND_KERNEL where end>? and start<?', (start,end)):
    kernels.append(row)
keys = {(r[2],r[3]) for r in kernels}
launches = {}
for row in db.execute('select start,end,globalTid,correlationId,nameId '
                     'from CUPTI_ACTIVITY_KIND_RUNTIME where end>? and start<?',
                     (start - 1000000000,end)):
    key = ((row[2] >> 24) << 24,row[3])
    if key in keys:
        assert key not in launches, ('ambiguous correlation',key)
        launches[key] = row
threads = {r[2] for r in launches.values()}
ranges = collections.defaultdict(list)
for a,b,tid,label,labelid in db.execute(
        'select start,end,globalTid,text,textId from NVTX_EVENTS '
        'where end>? and start<?', (start - 1000000000,end)):
    if tid in threads and b is not None:
        ranges[tid].append((a,b,label or names.get(labelid,'')))
requests = collections.defaultdict(list)
unmatched = []
for kernel in kernels:
    launch = launches.get((kernel[2],kernel[3]))
    if launch is None:
        unmatched.append(kernel)
    else:
        requests[launch[2]].append((launch[0],launch[1],kernel))
groups = collections.defaultdict(lambda: [0,0.0])
full_names = collections.defaultdict(lambda: [0,0.0])
for tid, items in requests.items():
    ordered = sorted(ranges[tid])
    active, deadlines, cursor = {}, [], 0
    for a,b,k in sorted(items):
        while cursor < len(ordered) and ordered[cursor][0] <= a:
            item = ordered[cursor]
            active[cursor] = item
            heapq.heappush(deadlines,(item[1],cursor))
            cursor += 1
        while deadlines and deadlines[0][0] < b:
            _,i = heapq.heappop(deadlines)
            active.pop(i,None)
        labels = tuple(r[2] for r in sorted(active.values()) if r[1] >= b)
        seconds = (min(k[1],end)-max(k[0],start))/1e9
        group = groups[(names[k[4]],labels)]
        group[0] += 1; group[1] += seconds
        group = full_names[names[k[5]]]
        group[0] += 1; group[1] += seconds
selected = {'alloc output bufs', 'batch compress', 'batch decompress',
            'GpuCoalesceBatches concat', 'hash partition', 'hash partition slice',
            'calculate part', 'contiguous_split', 'cudf::contiguous_split',
            'cudf::concatenate', 'copy compressed buffers'}
selected_ranges = collections.defaultdict(list)
range_totals = collections.defaultdict(lambda: [0, 0.0])
for x, y, tid, label, labelid in db.execute(
        'select start,end,globalTid,text,textId from NVTX_EVENTS '
        'where end>? and start<?', (start, end)):
    name = label or names.get(labelid, '')
    if name in selected:
        selected_ranges[tid].append((x, y, name))
        range_totals[name][0] += 1
        range_totals[name][1] += (min(y, end) - max(x, start)) / 1e9
api_requests = collections.defaultdict(list)
for x, y, tid, nameid in db.execute(
        'select start,end,globalTid,nameId from CUPTI_ACTIVITY_KIND_RUNTIME '
        'where end>? and start<?', (start, end)):
    if tid in selected_ranges:
        api_requests[tid].append((x, y, names[nameid]))
api_groups = collections.defaultdict(lambda: [0, 0.0])
for tid, items in api_requests.items():
    ordered = sorted(selected_ranges[tid])
    active, deadlines, cursor = {}, [], 0
    for x, y, api_name in sorted(items):
        while cursor < len(ordered) and ordered[cursor][0] <= x:
            active[cursor] = ordered[cursor]
            heapq.heappush(deadlines, (ordered[cursor][1], cursor))
            cursor += 1
        while deadlines and deadlines[0][0] < y:
            _, index = heapq.heappop(deadlines)
            active.pop(index, None)
        for _, boundary, name in active.values():
            if boundary >= y:
                value = api_groups[(name, api_name)]
                value[0] += 1
                value[1] += (min(y, end) - max(x, start)) / 1e9
result = {'classification':'Diagnostic kernel launch attribution; not query wall time',
          'window':window['name'],
          'selected_cpu_ranges': dict(range_totals),
          'cuda_api_within_ranges': [{'range': k[0], 'api': k[1], 'count': v[0],
                                     'summed_host_seconds': v[1]} for k,v in
                                    sorted(api_groups.items(), key=lambda p:-p[1][1])], 'matched_kernels':len(kernels)-len(unmatched),
          'unmatched_kernels':len(unmatched),
          'groups':[{'kernel':k[0],'enclosing_nvtx':k[1],'count':v[0],
                     'summed_gpu_seconds':v[1]} for k,v in
                    sorted(groups.items(),key=lambda p:-p[1][1])],
          'kernel_types':[{'name':k,'count':v[0],'summed_gpu_seconds':v[1]}
                          for k,v in sorted(full_names.items(),key=lambda p:-p[1][1])],
          'limits':['Kernel duration sums include parallel execution.',
                    'CPU NVTX containment identifies launch context, not a Spark plan node.',
                    'Parent and child CPU ranges overlap; do not add them together.',
                    'Host CUDA API time includes waits and is not pure CPU computation.',
                    'A native hash build may build the streamed side, not the broadcast side.']}
(trace/'all-kernel-attribution.json').write_text(json.dumps(result,indent=2)+'\n')
print(json.dumps({k: v for k, v in result.items() if k not in ('groups', 'kernel_types', 'cuda_api_within_ranges')}))
print(json.dumps(result['groups'][:15], indent=2))
