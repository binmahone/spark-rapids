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
# Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
# Licensed under the Apache License, Version 2.0.
set -euo pipefail
readonly work=${1:?Owned work directory required}
exec > >(tee "$work/evidence/prepare-observers.log") 2>&1
sudo apt-get install -y bpftrace linux-tools-common "linux-tools-$(uname -r)"
uname -a
perf --version
bpftrace --version
sudo bpftrace -lv 'tracepoint:vmscan:mm_vmscan_direct_reclaim_*'
for file in /proc/sys/vm/min_free_kbytes /proc/sys/vm/watermark_scale_factor \
    /proc/sys/vm/zone_reclaim_mode /sys/kernel/mm/lru_gen/enabled \
    /sys/kernel/mm/transparent_hugepage/enabled /sys/kernel/mm/transparent_hugepage/defrag; do
    echo "$file"
    cat "$file"
done
cat /proc/zoneinfo > "$work/evidence/initial-zoneinfo.txt"
cat /proc/buddyinfo > "$work/evidence/initial-buddyinfo.txt"
cat /proc/cmdline
lscpu
numactl --hardware
for queue in /sys/block/nvme*/queue; do
    echo "$queue"
    cat "$queue/read_ahead_kb" "$queue/scheduler"
done
findmnt -T /opt/dlami/nvme
nvidia-smi --query-gpu=index,pci.bus_id,driver_version,name --format=csv
nvidia-smi topo -m
sudo dmesg > "$work/evidence/initial-dmesg.txt"
printf '0\n' > "$work/evidence/prepare-observers.exit"
