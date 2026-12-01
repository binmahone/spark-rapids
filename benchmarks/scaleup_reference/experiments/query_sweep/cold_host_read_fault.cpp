/*
 * Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * 
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 * 
 *     http://www.apache.org/licenses/LICENSE-2.0
 * 
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
/* Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 * Test-only direct-read error injection; excluded from benchmark deployment.
 */
#include <cerrno>
#include <cstdlib>
#include <dlfcn.h>
#include <fcntl.h>
#include <unistd.h>

extern "C" ssize_t pread64(int fd, void* dst, size_t bytes, off64_t offset)
{
  static const auto real = reinterpret_cast<decltype(&pread64)>(dlsym(RTLD_NEXT, "pread64"));
  const int flags = fcntl(fd, F_GETFL);
  if (flags >= 0 && (flags & O_DIRECT)) {
    if (getenv("SCALEUP_TEST_SHORT_READ")) return 0;
    errno = EIO;
    return -1;
  }
  return real(fd, dst, bytes, offset);
}
