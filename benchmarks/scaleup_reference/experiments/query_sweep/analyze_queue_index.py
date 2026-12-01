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
"""Compare queue index implementations with fixed SQL, native code and scan work."""
import argparse
import hashlib
import json
from pathlib import Path
from analyze_critical_path import pressure, schedule
from finalize_sol_reuse import normalize

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--work',type=Path,required=True)
p.add_argument('--labels',nargs='+',required=True)
p.add_argument('--output',type=Path,required=True)
a=p.parse_args();reference=None;runs=[]
for label in a.labels:
    directory=a.work/'code-profile'/label
    state=json.loads((directory/'state.json').read_text())
    assert state['status']=='completed' and state['mode']=='control'
    assert state['frozen_native_directory'] and state['pinned_copy_threshold']==0
    assert not any(state.get(k) for k in ('codec_library','concat_probe','scan_copy_probe',
        'packed_view','shuffle_copy_probe','nvcomp_policy','mmap_policy','native_io_priority'))
    policy=state['queue_index_probe'];mode=policy['mode']
    assert len(policy['runtime_proof'])==8 and len(policy['runtime_module_mappings'])==8
    run=Path(state['run']);config=json.loads((run/'config.json').read_text())
    profiles=json.loads((run/'profiles.json').read_text())
    agent='-javaagent:'+str(a.work/'queue-index-probe/queue-index-probe.jar')+'='+mode
    for profile in profiles.values():
        for key,value in profile.items():
            if isinstance(value,str):
                value=value.replace(run.name,'<run>')
                if key in ('spark.driver.extraJavaOptions','spark.executor.extraJavaOptions'):
                    assert agent in value
                    value=value.replace(agent,agent.rsplit('=',1)[0]+'=<policy>')
                profile[key]=value
    timeline=schedule(run);parity=[];samples=[]
    for sample in state['result']['samples']:
        assert sample['validation']['status']=='passed'
        token=f"q{sample['query']}-iteration{sample['iteration']}"
        plan=normalize((run/'applications/suite'/(token+'.executed.txt')).read_text())
        fixed={k:sample[k] for k in ('query','iteration','sql_sha256','case_conf','reader_metrics')}
        fixed['plan_sha256']=hashlib.sha256(plan.encode()).hexdigest();parity.append(fixed)
        samples.append({**fixed,**{k:sample[k] for k in ('sql_seconds','cleanup_seconds',
            'sql_plus_cleanup_seconds')},'pressure':pressure(directory,timeline[token]['window']),
            'schedule':timeline[token],'plan_metrics':sample['plan_metrics']})
    fixed={'engine_sha256':config['engine_sha256'],'profiles':profiles,'rows':parity,
        'probe_artifact':policy['manifest']['agent_sha256']}
    if reference is None:reference=fixed
    else:
        for key in fixed:assert fixed[key]==reference[key],(label,key)
    runs.append({'label':label,'mode':mode,'samples':samples})
a.output.write_text(json.dumps({'runs':runs,
    'parity':'Engine, native library, instrumentation, SQL, normalized plans and scan work match; queue heap index storage differs.',
    'limits':['Frozen queue class hashes are checked before replacement; the agent verifies PendingTransferRequest polling from UCXShuffleTransport in all eight executors.',
        'Both arms use the same first-call proof instrumentation.',
        'Cache residency is observed, not reset. Inspect storage reads and memory pressure.',
        'Task CPU sums and operator time sums overlap and are not SQL wall seconds.']},indent=2)+'\n')
