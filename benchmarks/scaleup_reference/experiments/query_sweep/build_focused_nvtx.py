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
"""Build and exercise the selective diagnostic range agent against the frozen reference."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
a = p.parse_args()
w = a.work
here = Path(__file__).resolve().parent
out = w / 'focused-nvtx'
out.mkdir(exist_ok=False)
engine = w / 'artifacts/decimal-null-copy/cudf-spark_2.12-26.12.0-SNAPSHOT-cuda13.jar'
assert hashlib.sha256(engine.read_bytes()).hexdigest() == 'ec38a58426e662ce99a433e806a66fa927bb011c014465a5df0b0c31ded4d1cc'
assert not subprocess.check_output(['nvidia-smi', '--query-compute-apps=pid', '--format=csv,noheader'], text=True).strip()
asm = w / 'shuffle-decode-arena/shuffle-decode-arena.jar'
cp = str(engine) + ':' + str(asm)
classes = out / 'classes'
classes.mkdir()
commands = []
def run(command, label):
    commands.append(command)
    with (out / (label + '.log')).open('x') as log:
        subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True, timeout=120)
run([str(w / 'jdk17/bin/javac'), '--release', '8', '-cp', cp, '-d', str(classes),
     str(here / 'FocusedNvtxProbe.java')], 'javac')
agent = out / 'focused-nvtx.jar'
with zipfile.ZipFile(agent, 'w', compression=zipfile.ZIP_DEFLATED) as z:
    z.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\n'
               'Premain-Class: com.nvidia.spark.rapids.experiments.FocusedNvtxProbe\n\n')
    for c in classes.rglob('*.class'):
        z.write(c, str(c.relative_to(classes)))
    with zipfile.ZipFile(asm) as dep:
        for name in dep.namelist():
            if name.startswith('org/apache/xbean/asm9/') and name.endswith('.class'):
                z.writestr(name, dep.read(name))
run([str(w / 'jdk17/bin/java'), '-ea', '-Xverify:all', '-Dai.rapids.cudf.nvtx.enabled=true',
     '-javaagent:' + str(agent), '-cp', str(agent) + ':' + str(engine) + ':'
     + json.loads((w / 'evidence/deployment.json').read_text())['spark_home'] + '/jars/*',
     'com.nvidia.spark.rapids.experiments.FocusedNvtxProbe'], 'test')
manifest = {'source_revision': subprocess.check_output(['git', '-C', str(here), 'rev-parse', 'HEAD'], text=True).strip(),
            'source_dirty': bool(subprocess.check_output(['git', '-C', str(here), 'status', '--porcelain'], text=True)),
            'agent_sha256': hashlib.sha256(agent.read_bytes()).hexdigest(), 'tests_passed': True,
            'commands': commands,
            'limits': ['Diagnostic only: selected Java stack ranges, all native ranges, no Java unique ranges.',
                       'Results are excluded from benchmark scores.']}
(out / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
print(json.dumps(manifest, indent=2))
