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
"""Verify physical PCIe roots before assigning the diagnostic copy leases."""
import argparse
from collections import defaultdict
import json
from pathlib import Path
import subprocess

p = argparse.ArgumentParser(description=__doc__)
p.add_argument('--work', type=Path, required=True)
p.add_argument('--output-name', choices=('native-scan-copy', 'native-scan-copy-paced', 'native-scan-copy-serial', 'native-scan-copy-batch'), default='native-scan-copy')
a = p.parse_args()
groups = defaultdict(list)
for line in subprocess.check_output(['nvidia-smi', '--query-gpu=index,uuid,pci.bus_id',
                                    '--format=csv,noheader'], text=True).splitlines():
    index, uuid, bus = map(str.strip, line.split(','))
    domain, pci_bus, device = bus.lower().split(':')
    path = (Path('/sys/bus/pci/devices') / f'{domain[-4:]}:{pci_bus}:{device}').resolve()
    upstream = next(parent for parent in path.parents if parent.name.startswith('pci0000:'))
    groups[str(upstream)].append({'index': int(index), 'uuid': uuid, 'path': str(path)})
assert len(groups) == 4 and all(len(v) == 2 for v in groups.values())
rows = []
for group, members in sorted(groups.items()):
    label = group.rsplit('/', 1)[-1].replace(':', '-')
    rows.extend(member['uuid'] + '=' + label + '\n' for member in members)
root = a.work / a.output_name
(root / 'gpu-pairs.properties').write_text(''.join(rows))
(root / 'gpu-pairs.json').write_text(json.dumps(groups, indent=2) + '\n')
