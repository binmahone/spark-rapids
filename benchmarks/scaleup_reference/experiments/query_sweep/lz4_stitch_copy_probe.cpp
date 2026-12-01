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
/*
 * SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES.
 * SPDX-License-Identifier: Apache-2.0
 */
#include <cuda_runtime.h>
#include <jni.h>
#include <atomic>
#include <cstdio>
#include <cstdint>
#include <new>
#include <vector>

extern "C" JNIEXPORT void JNICALL
Java_com_nvidia_spark_rapids_experiments_Lz4StitchCopyProbe_copyBatch(
    JNIEnv* env, jclass, jlongArray dst_array, jlongArray src_array,
    jlongArray size_array, jlong stream)
{
  try {
    if (!dst_array || !src_array || !size_array) {
      env->ThrowNew(env->FindClass("java/lang/IllegalArgumentException"), "Missing copy arrays");
      return;
    }
    auto const count = env->GetArrayLength(size_array);
    if (env->GetArrayLength(dst_array) != count || env->GetArrayLength(src_array) != count) {
      env->ThrowNew(env->FindClass("java/lang/IllegalArgumentException"), "Copy array mismatch");
      return;
    }
    std::vector<jlong> dst_values(count), src_values(count), size_values(count);
    env->GetLongArrayRegion(dst_array, 0, count, dst_values.data());
    if (env->ExceptionCheck()) return;
    env->GetLongArrayRegion(src_array, 0, count, src_values.data());
    if (env->ExceptionCheck()) return;
    env->GetLongArrayRegion(size_array, 0, count, size_values.data());
    if (env->ExceptionCheck()) return;
    std::vector<void*> destinations;
    std::vector<void const*> sources;
    std::vector<size_t> sizes;
    destinations.reserve(count); sources.reserve(count); sizes.reserve(count);
    for (jsize i = 0; i < count; ++i) {
      if (size_values[i] < 0 || (size_values[i] && (!dst_values[i] || !src_values[i]))) {
        env->ThrowNew(env->FindClass("java/lang/IllegalArgumentException"), "Invalid device copy");
        return;
      }
      if (!size_values[i]) continue;
      destinations.push_back(reinterpret_cast<void*>(dst_values[i]));
      sources.push_back(reinterpret_cast<void const*>(src_values[i]));
      sizes.push_back(static_cast<size_t>(size_values[i]));
    }
    if (sizes.empty()) return;
#ifdef STITCH_COPY_TEST_NOOP
    return;
#endif
    cudaMemcpyAttributes attributes{};
    attributes.srcAccessOrder = cudaMemcpySrcAccessOrderStream;
    size_t first_attribute_index = 0;
    auto const result = cudaMemcpyBatchAsync(destinations.data(), sources.data(), sizes.data(),
        sizes.size(), &attributes, &first_attribute_index, 1,
        reinterpret_cast<cudaStream_t>(stream));
    if (result != cudaSuccess) {
      env->ThrowNew(env->FindClass("java/lang/RuntimeException"), cudaGetErrorString(result));
      return;
    }
    static std::atomic<bool> first{true};
    if (first.exchange(false)) {
      std::fprintf(stderr, "STITCH_BATCH_API_SUBMITTED copies=%zu source_order=stream\n", sizes.size());
    }
  } catch (std::bad_alloc const&) {
    env->ThrowNew(env->FindClass("java/lang/OutOfMemoryError"), "Copy metadata allocation failed");
  }
}
