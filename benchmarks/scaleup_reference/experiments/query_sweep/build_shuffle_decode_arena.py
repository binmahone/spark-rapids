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
"""Build a portable diagnostic agent and run explicit host or GPU checks."""
import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import zipfile

HERE = Path(__file__).resolve().parent
ENGINE_SHA = 'ec38a58426e662ce99a433e806a66fa927bb011c014465a5df0b0c31ded4d1cc'


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--engine', type=Path, required=True)
    parser.add_argument('--spark-jars', type=Path, required=True)
    parser.add_argument('--jdk', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--gpu', action='store_true')
    args = parser.parse_args()
    assert sha(args.engine) == ENGINE_SHA, 'Unexpected reference engine'
    asm, = args.spark_jars.glob('xbean-asm9-shaded-*.jar')
    args.output.mkdir(parents=True, exist_ok=False)
    classes = args.output / 'classes'
    classes.mkdir()
    sources = [HERE / (name + '.java') for name in
               ('ShuffleDecodeArenaProbe', 'ShuffleDecodeArenaProbeTest')]
    classpath = str(args.engine) + ':' + str(args.spark_jars / '*')
    commands = []

    def run(command, label):
        commands.append(list(map(str, command)))
        with (args.output / (label + '.log')).open('x') as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                           check=True, timeout=180)

    run([str(args.jdk / 'bin/javac'), '--release', '8', '-cp', classpath,
         '-d', str(classes), *map(str, sources)], 'javac')
    agent = args.output / 'shuffle-decode-arena.jar'
    with zipfile.ZipFile(agent, 'w', compression=zipfile.ZIP_DEFLATED) as jar:
        jar.writestr('META-INF/MANIFEST.MF', 'Manifest-Version: 1.0\n'
                     'Premain-Class: com.nvidia.spark.rapids.experiments.ShuffleDecodeArenaProbe\n\n')
        for path in sorted(classes.rglob('*.class')):
            jar.write(path, str(path.relative_to(classes)))
        with zipfile.ZipFile(asm) as dependency:
            for name in dependency.namelist():
                if name.startswith('org/apache/xbean/asm9/') and name.endswith('.class'):
                    jar.writestr(name, dependency.read(name))
    modes = ['host', 'load-control', 'load-arena']
    if args.gpu:
        modes += ['control', 'arena']
    for mode in modes:
        command = [str(args.jdk / 'bin/java'), '-ea', '-Xverify:all']
        if mode != 'host':
            command += ['-javaagent:' + str(agent) + '=' + mode.removeprefix('load-') + ',1048576']
        command += ['-cp', str(agent) + ':' + classpath,
                    'com.nvidia.spark.rapids.experiments.ShuffleDecodeArenaProbeTest',
                    'load' if mode.startswith('load-') else mode]
        run(command, 'test-' + mode)
    manifest = {'engine_sha256': ENGINE_SHA, 'agent_sha256': sha(agent),
                'sources': {p.name: sha(p) for p in sources}, 'commands': commands,
                'source_revision': subprocess.check_output(
                    ['git', '-C', str(HERE), 'rev-parse', 'HEAD'], text=True).strip(),
                'source_dirty': bool(subprocess.check_output(
                    ['git', '-C', str(HERE), 'status', '--porcelain'], text=True)),
                'host_tests_passed': True, 'gpu_tests_passed': args.gpu,
                'limits': ['Diagnostic agent, not an integrated production implementation.',
                           'Only LZ4 output allocations change; codec and payload stay unchanged.',
                           'Sharing extends backing-buffer lifetime to the last live slice.',
                           'A single oversized fragment retains its original allocation size.']}
    (args.output / 'manifest.json').write_text(json.dumps(manifest, indent=2) + '\n')
    print(json.dumps(manifest, indent=2))


if __name__ == '__main__':
    main()
