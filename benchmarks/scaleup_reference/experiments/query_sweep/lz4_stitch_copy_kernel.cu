/*
 * SPDX-FileCopyrightText: Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES.
 * SPDX-License-Identifier: Apache-2.0
 */
#include <cuda_runtime.h>
#include <jni.h>
#include <atomic>
#include <cstdio>
#include <cstdint>

namespace {
__global__ void stitch_disjoint_chunks(uint64_t const* metadata, int count)
{
  for (uint64_t copy = blockIdx.x; copy < static_cast<uint64_t>(count); copy += gridDim.x) {
    auto* dst = reinterpret_cast<uint8_t*>(metadata[copy]);
    auto const* src = reinterpret_cast<uint8_t const*>(metadata[count + copy]);
    auto const bytes = metadata[2LL * count + copy];
    if (((metadata[copy] | metadata[count + copy]) & 15) == 0) {
      auto* dst_vectors = reinterpret_cast<uint4*>(dst);
      auto const* src_vectors = reinterpret_cast<uint4 const*>(src);
      for (uint64_t offset = threadIdx.x; offset < bytes / 16; offset += blockDim.x) {
        dst_vectors[offset] = src_vectors[offset];
      }
      for (uint64_t offset = (bytes / 16) * 16 + threadIdx.x; offset < bytes; offset += blockDim.x) {
        dst[offset] = src[offset];
      }
    } else {
      for (uint64_t offset = threadIdx.x; offset < bytes; offset += blockDim.x) {
        dst[offset] = src[offset];
      }
    }
  }
}
}

extern "C" JNIEXPORT void JNICALL
Java_com_nvidia_spark_rapids_experiments_Lz4StitchCopyProbe_copyKernel(
    JNIEnv* env, jclass, jlong metadata, jint count, jlong stream)
{
  if (count < 0 || (count && !metadata)) {
    env->ThrowNew(env->FindClass("java/lang/IllegalArgumentException"), "Invalid copy metadata");
    return;
  }
  if (count == 0) return;
#ifdef STITCH_COPY_TEST_NOOP
  return;
#endif
  int const blocks = count < 65535 ? count : 65535;
  stitch_disjoint_chunks<<<blocks, 256, 0, reinterpret_cast<cudaStream_t>(stream)>>>(
      reinterpret_cast<uint64_t const*>(metadata), count);
  auto const result = cudaGetLastError();
  if (result != cudaSuccess) {
    env->ThrowNew(env->FindClass("java/lang/RuntimeException"), cudaGetErrorString(result));
    return;
  }
  static std::atomic<bool> first{true};
  if (first.exchange(false)) {
    std::fprintf(stderr, "STITCH_KERNEL_SUBMITTED copies=%d stream_ordered=true\n", count);
  }
}
