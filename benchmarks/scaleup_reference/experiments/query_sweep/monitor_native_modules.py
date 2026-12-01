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
"""Capture module mappings once for each owned executor without hashing during SQL."""
import argparse
import json
import os
from pathlib import Path
import signal
import time

p=argparse.ArgumentParser(description=__doc__)
p.add_argument('--work',type=Path,required=True)
p.add_argument('--output',type=Path,required=True)
p.add_argument('--expected-directory',type=Path,required=True)
p.add_argument('--controller',type=Path)
p.add_argument('--expected-ucx-module',type=Path)
a=p.parse_args()
expected=a.expected_directory/'libcudf.so'
expected_stat=expected.stat()
running=True
seen=set()

def stop(*args):
 global running
 running=False

signal.signal(signal.SIGTERM,stop)
signal.signal(signal.SIGINT,stop)
with a.output.open('x',buffering=1) as output:
 while running:
  for proc in Path('/proc').iterdir():
   if not proc.name.isdigit() or proc.name in seen:continue
   try:
    command=(proc/'cmdline').read_bytes()
    if proc.stat().st_uid!=os.getuid() or str(a.work).encode() not in command or b'CoarseGrainedExecutorBackend' not in command:continue
    lines=(proc/'maps').read_text().splitlines()
    selected=[line for line in lines if any(name in line for name in ('libcudf.so','libstdc++.so','libgcc_s.so','libz.so','libuct_cuda.so'))]
    cudf=[line.split() for line in selected if 'libcudf.so' in line]
    if not cudf:continue
    assert all(int(row[4])==expected_stat.st_ino and Path(row[5]).resolve()==expected.resolve() for row in cudf),selected
    if a.expected_ucx_module:
     ucx=[line.split() for line in selected if 'libuct_cuda.so' in line]
     if not ucx:continue
     assert all(int(row[4])==a.expected_ucx_module.stat().st_ino and Path(row[5]).resolve()==a.expected_ucx_module.resolve() for row in ucx),ucx
    output.write(json.dumps({'pid':int(proc.name),'start_time':(proc/'stat').read_text().rsplit(')',1)[1].split()[19],
                            'expected_ucx_module':str(a.expected_ucx_module) if a.expected_ucx_module else None,
                            'expected_library':str(expected),'expected_inode':expected_stat.st_ino,
                            'unix_ns':time.time_ns(),'maps':selected})+'\n')
    seen.add(proc.name)
    if len(seen)>8:
     if a.controller:
      owner=json.loads(a.controller.read_text())
      parent=Path('/proc')/str(owner['pid'])
      assert parent.stat().st_uid==owner['owner_uid']==os.getuid()
      assert (parent/'stat').read_text().rsplit(')',1)[1].split()[19]==str(owner['start_time'])
      parent_command=(parent/'cmdline').read_bytes()
      assert b'run_code_profile.py' in parent_command and str(a.work).encode() in parent_command
      os.kill(owner['pid'],signal.SIGTERM)
     raise RuntimeError('Executor replacement invalidates this eight-executor native-library trial')
   except (FileNotFoundError,ProcessLookupError,PermissionError):continue
  time.sleep(.5)
