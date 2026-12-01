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
#include "cudf_jni_apis.hpp"
#include "lenc.hpp"
#include "../probe_allocator.hpp"
#include <atomic>
#include <bit>
#include <cstdio>
extern "C" {
JNIEXPORT jlongArray JNICALL
Java_com_nvidia_spark_rapids_LshfNative_splitAndEncodeShuffleNative(JNIEnv* env,
                                                                        jclass,
                                                                        jlong j_table_view,
                                                                        jintArray j_splits)
{
  JNI_TRY
  {
    cudf::jni::auto_set_device(env);
    auto const* tv = reinterpret_cast<cudf::table_view const*>(j_table_view);
    cudf::jni::native_jintArray sp(env, j_splits);
    std::vector<cudf::size_type> splits(sp.data(), sp.data() + sp.size());

    auto [data_buf, offs_buf] = rapids::jni::lenc::split_and_encode_shuffle_to_device(*tv, splits);
    auto data_owner = std::make_unique<rmm::device_buffer>(std::move(data_buf));
    auto* data_ptr = data_owner.get();
    auto offs_owner = std::make_unique<rmm::device_buffer>(std::move(offs_buf));
    auto* offs_ptr = offs_owner.get();

    cudf::jni::native_jlongArray ret(env, 6);
    ret[0] = reinterpret_cast<jlong>(data_ptr->data());
    ret[1] = static_cast<jlong>(data_ptr->size());
    ret[2] = reinterpret_cast<jlong>(data_ptr);
    ret[3] = reinterpret_cast<jlong>(offs_ptr->data());
    ret[4] = static_cast<jlong>(offs_ptr->size());
    ret[5] = reinterpret_cast<jlong>(offs_ptr);
    auto result = ret.get_jArray();
    if (!env->ExceptionCheck()) { data_owner.release(); offs_owner.release(); }
    return result;
  }
  JNI_CATCH(env, nullptr);
}

JNIEXPORT jlongArray JNICALL Java_com_nvidia_spark_rapids_LshfNative_decodeLshfDeviceBuffersNative(
  JNIEnv* env, jclass, jlongArray j_dev_addrs, jlongArray j_dev_lens, jintArray j_type_ids, jintArray j_scales)
{
  JNI_TRY
  {
    cudf::jni::auto_set_device(env);
    cudf::jni::native_jlongArray addrs(env, j_dev_addrs);
    cudf::jni::native_jlongArray lens(env, j_dev_lens);
    cudf::jni::native_jintArray tids(env, j_type_ids);
    cudf::jni::native_jintArray scales(env, j_scales);
    CUDF_EXPECTS(addrs.size() == lens.size(), "dev_addrs and dev_lens length mismatch");
    CUDF_EXPECTS(tids.size() == scales.size(), "type_ids and scales length mismatch");
    std::vector<uint8_t const*> d_bufs(static_cast<size_t>(addrs.size()));
    std::vector<size_t> d_lens(static_cast<size_t>(lens.size()));
    for (int i = 0; i < addrs.size(); ++i) {
      d_bufs[static_cast<size_t>(i)] = std::bit_cast<uint8_t const*>(addrs[i]);
      d_lens[static_cast<size_t>(i)] = static_cast<size_t>(lens[i]);
    }
    std::vector<cudf::data_type> col_types;
    col_types.reserve(static_cast<size_t>(tids.size()));
    for (int i = 0; i < tids.size(); ++i) {
      auto tid = static_cast<cudf::type_id>(tids[i]);
      if (tid == cudf::type_id::DECIMAL32 || tid == cudf::type_id::DECIMAL64 ||
          tid == cudf::type_id::DECIMAL128) {
        col_types.emplace_back(tid, scales[i]);
      } else {
        col_types.emplace_back(tid);
      }
    }
    auto tbl = rapids::jni::lenc::decode_lshf_device_buffers(d_bufs, d_lens, col_types);
    return cudf::jni::convert_table_for_return(env, std::move(tbl));
  }
  JNI_CATCH(env, nullptr);
}


}

extern "C" JNIEXPORT void JNICALL
Java_com_nvidia_spark_rapids_LshfNative_verifyAllocator(JNIEnv* env, jclass) {
  JNI_TRY { cudf::jni::auto_set_device(env); verify_shared_probe_allocator(); }
  JNI_CATCH(env, );
}

#include <cudf/copying.hpp>
extern "C" JNIEXPORT void JNICALL
Java_com_nvidia_spark_rapids_LshfNative_closeBuffer(JNIEnv* env, jclass, jlong buffer) {
  JNI_TRY { delete reinterpret_cast<rmm::device_buffer*>(buffer); }
  JNI_CATCH(env, );
}
extern "C" JNIEXPORT jlongArray JNICALL
Java_com_nvidia_spark_rapids_LshfNative_roundTripSliceNative(
  JNIEnv* env, jclass, jlong handle, jint start, jint end) {
  JNI_TRY {
    cudf::jni::auto_set_device(env);
    verify_shared_probe_allocator();
    auto const& table = *reinterpret_cast<cudf::table_view const*>(handle);
    auto slice = cudf::slice(table, {start, end}).front();
    auto [data, offsets] = rapids::jni::lenc::split_and_encode_shuffle_to_device(slice, {});
    size_t const prefix = 28 + (table.num_columns() + 7) / 8;
    auto stream = cudf::get_default_stream();
    rmm::device_buffer aligned(data.size() - prefix, stream);
    CUDF_CUDA_TRY(cudaMemcpyAsync(aligned.data(),
      static_cast<uint8_t const*>(data.data()) + prefix, aligned.size(),
      cudaMemcpyDeviceToDevice, stream.get()));
    std::vector<cudf::data_type> types;
    for (auto col : table) { types.push_back(col.type()); }
    auto result = rapids::jni::lenc::decode_lshf_device_buffers(
      {static_cast<uint8_t const*>(aligned.data())}, {aligned.size()}, types);
    return cudf::jni::convert_table_for_return(env, std::move(result));
  }
  JNI_CATCH(env, nullptr);
}
