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
"""Measure per-process CUDA interval unions within recorded Spark SQL windows."""
import argparse
import json
from pathlib import Path
import sqlite3


def merged(intervals):
    result = []
    for start, end in sorted(intervals):
        if result and start <= result[-1][1]:
            result[-1][1] = max(result[-1][1], end)
        else:
            result.append([start, end])
    return result


def duration(intervals):
    return sum(end - start for start, end in intervals) / 1e9


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--work', type=Path, required=True)
    parser.add_argument('--mode', choices=('none', 'lz4', 'arena'), required=True)
    parser.add_argument('--stitch-copy', choices=('batch', 'kernel'))
    args = parser.parse_args()
    deployment = json.loads((args.work / 'evidence/deployment.json').read_text())
    suffix = args.mode + '-focused'
    if args.stitch_copy:
        assert args.mode == 'lz4'
        suffix += '-stitch-' + args.stitch_copy
    trace = Path(deployment['scratch_root']) / ('q7-shuffle-trace-' + suffix)
    state = json.loads((args.work / 'q7-shuffle' / ('trace-' + suffix) / 'state.json').read_text())
    assert state['status'] == 'completed' and state['diagnostic_nvtx']
    assert (trace / 'exit').read_text().strip() == '0'
    app = Path(state['run']) / 'applications/suite'
    profile = json.loads((app / 'profile.json').read_text())
    events = Path(profile['spark.eventLog.dir'].removeprefix('file://'))
    windows = {}
    for path in events.iterdir():
        if not path.is_file() or path.name.startswith('.'):
            continue
        assert not path.name.endswith('.inprogress')
        for line in path.open():
            if 'SparkListenerSQLExecution' not in line:
                continue
            event = json.loads(line)
            key = event['executionId']
            if event.get('description', '').startswith('q7-iteration'):
                windows[key] = {'name': event['description'], 'start_ms': event['time']}
            elif event['Event'].endswith('SQLExecutionEnd') and key in windows:
                windows[key]['end_ms'] = event['time']
    assert len(windows) == 2 and all('end_ms' in row for row in windows.values())
    db = sqlite3.connect(f'file:{trace / "q7.sqlite"}?mode=ro', uri=True)
    epoch = db.execute('select utcEpochNs from TARGET_INFO_SESSION_START_TIME').fetchone()[0]
    copy_kinds = dict(db.execute('select id,label from ENUM_CUDA_MEMCPY_OPER'))
    pids = [row[0] for row in db.execute(
        'select distinct globalPid from CUPTI_ACTIVITY_KIND_KERNEL order by globalPid')]
    assert len(pids) == 8
    result = {'classification': 'Diagnostic; excluded from SOL scores',
              'trace_epoch_ns': epoch, 'decode_agent_revision': state['agent']['source_revision'],
              'stitch_copy': state.get('stitch_copy'),
              'limits': ['CUDA device IDs are process-local; results group by executor process.',
                         'Interval presence is not SM utilization or achieved hardware bandwidth.',
                         'Copy-only time is not an achievable query speedup estimate.',
                         'SQL event windows exclude some driver-side SQL action overhead.',
                         'Clock alignment uses trace UTC origin and millisecond Spark event times.'],
              'windows': []}
    for window in sorted(windows.values(), key=lambda row: row['start_ms']):
        start = window['start_ms'] * 1000000 - epoch
        end = window['end_ms'] * 1000000 - epoch
        assert 0 < start < end
        rows = []
        for pid in pids:
            def intervals(table, extra=''):
                return merged((max(a, start), min(b, end)) for a, b in db.execute(
                    f'select start,end from {table} where globalPid=? and end>? '
                    f'and start<? {extra}', (pid, start, end)))
            kernels = intervals('CUPTI_ACTIVITY_KIND_KERNEL')
            h2d = intervals('CUPTI_ACTIVITY_KIND_MEMCPY', 'and copyKind=1')
            copies_all = intervals('CUPTI_ACTIVITY_KIND_MEMCPY')
            combined_all = merged(kernels + copies_all)
            combined = merged(kernels + h2d)
            overlap = duration(kernels) + duration(h2d) - duration(combined)
            streams = db.execute('select streamId,count(*),sum(bytes) '
                                 'from CUPTI_ACTIVITY_KIND_MEMCPY where globalPid=? '
                                 'and end>? and start<? and copyKind=1 group by streamId',
                                 (pid, start, end)).fetchall()
            rows.append({'global_pid': pid, 'h2d_stream_counts_bytes': streams,
                         'kernel_union_seconds': duration(kernels),
                         'h2d_union_seconds': duration(h2d),
                         'all_copy_union_seconds': duration(copies_all),
                         'kernel_or_copy_union_seconds': duration(combined_all),
                         'neither_kernel_nor_any_copy_seconds': (end-start)/1e9-duration(combined_all),
                         'h2d_kernel_overlap_seconds': overlap,
                         'h2d_without_kernel_seconds': duration(h2d) - overlap,
                         'neither_kernel_nor_h2d_seconds': (end-start)/1e9-duration(combined)})
        top = db.execute('select s.value,sum(min(k.end,?)-max(k.start,?))/1e9 as seconds '
                         'from CUPTI_ACTIVITY_KIND_KERNEL k join StringIds s on s.id=k.shortName '
                         'where k.end>? and k.start<? group by s.value order by seconds desc limit 12',
                         (end, start, start, end)).fetchall()
        copies = db.execute('select copyKind,count(*),sum(bytes),min(bytes),max(bytes), '
                            'sum(min(end,?)-max(start,?))/1e9 '
                            'from CUPTI_ACTIVITY_KIND_MEMCPY where end>? and start<? '
                            'group by copyKind', (end,start,start,end)).fetchall()
        nvtx = db.execute('select coalesce(n.text,s.value),count(*), '
                          'sum(min(n.end,?)-max(n.start,?))/1e9 '
                          'from NVTX_EVENTS n left join StringIds s on s.id=n.textId '
                          'where n.end>? and n.start<? group by coalesce(n.text,s.value)',
                          (end,start,start,end)).fetchall()
        selected_ranges = [r for r in nvtx if r[0] and
            any(word in r[0].lower() for word in ('shuffle', 'consume', 'release', 'acquire', 'alloc', 'lz4', 'decompress', 'compress', 'concat', 'partition', 'split', 'pack'))]
        result['windows'].append({**window, 'sql_event_seconds': (end-start)/1e9,
                                  'copy_totals': [{'kind':copy_kinds[r[0]], 'count':r[1],
                                      'bytes':r[2], 'min_bytes':r[3], 'max_bytes':r[4],
                                      'summed_seconds':r[5]} for r in copies],
                                  'selected_nvtx_ranges': selected_ranges,
                                  'executors': rows, 'top_kernels_summed_seconds': top})
    output = trace / 'timeline-analysis.json'
    output.write_text(json.dumps(result, indent=2) + '\n')
    for window in result['windows']:
        print(window['name'], 'event_seconds', window['sql_event_seconds'])
        for key in ('kernel_union_seconds', 'h2d_union_seconds',
                    'h2d_kernel_overlap_seconds', 'h2d_without_kernel_seconds'):
            values = [row[key] for row in window['executors']]
            print(key, 'min', min(values), 'mean', sum(values)/len(values), 'max', max(values))
        print('top_kernels_summed_seconds', window['top_kernels_summed_seconds'][:5])


if __name__ == '__main__':
    main()
