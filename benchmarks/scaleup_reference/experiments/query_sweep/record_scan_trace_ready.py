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
"""Record the profiler's collection-start callback before launching GPU executors."""
import json
import os
from pathlib import Path
import sys
import time

directory = Path(sys.argv[1])
assert os.environ['NSYS_SESSION_NAME'] == sys.argv[2]
with (directory / 'nsys-ready.json').open('x') as stream:
    json.dump({'session': os.environ['NSYS_SESSION_NAME'], 'time_unix_ns': time.time_ns(),
               'monotonic_ns': time.monotonic_ns()}, stream)
