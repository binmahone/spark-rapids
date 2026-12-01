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
"""Sample the native adapter's persistent per-process counters without GPU polling."""
import argparse
import json
from pathlib import Path
import signal
import struct
import time

NAMES = ['eligible', 'buffered', 'direct', 'direct_bytes', 'cold', 'resident',
         'mixed', 'inspect_fail', 'direct_fail', 'request_bytes', 'mixed_direct',
         'pressure_active', 'pressure_inactive', 'pressure_invalid']

def snapshot(directory):
    result = {}
    for p in directory.glob('*.bin'):
        raw = p.read_bytes()
        if len(raw) not in (80, 88, 112):
            continue
        values = struct.unpack('=' + str(len(raw) // 8) + 'Q', raw)
        result[p.stem] = dict(zip(NAMES, (*values, *([0] * (len(NAMES) - len(values))))))
    return result

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--directory', required=True)
    a = p.parse_args()
    directory = Path(a.directory)
    running = True
    def stop(*unused):
        nonlocal running
        running = False
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with (directory / 'native.jsonl').open('x', buffering=1) as output:
        while running:
            processes = snapshot(directory / 'native-counters')
            totals = {k: sum(v[k] for v in processes.values()) for k in NAMES}
            output.write(json.dumps({'time_unix_ns': time.time_ns(), 'processes': processes,
                                    'totals': totals}) + '\n')
            time.sleep(1)

if __name__ == '__main__':
    main()
