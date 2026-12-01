#!/usr/bin/env bash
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
set -euo pipefail
readonly work=${1:?Absolute owned work directory is required}
readonly suite=$(cd "$(dirname "$0")/../.." && pwd)
python3 - "$work" "$suite" <<'PY'
from pathlib import Path
import sys
sys.path.insert(0, str(Path(sys.argv[2]) / 'scripts'))
import services
work = Path(sys.argv[1]).resolve()
for state in sorted(work.glob('results*/*/applications/suite/driver-service.json')):
    services.stop(state)
for state in sorted(work.glob('results*/*/services/*/*.json')):
    if not state.name.endswith('.stopped.json'):
        services.stop(state)
PY
