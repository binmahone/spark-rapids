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
package com.nvidia.spark.rapids;

import ai.rapids.cudf.DType;
import ai.rapids.cudf.DeviceMemoryBuffer;
import ai.rapids.cudf.NativeDepsLoader;
import ai.rapids.cudf.Table;
import java.util.concurrent.atomic.AtomicLong;

/** Isolated UCX codec bridge; native code is built against the frozen cuDF dependency. */
public final class LshfNative {
  private static final AtomicLong ENCODE = new AtomicLong();
  private static final AtomicLong DECODE = new AtomicLong();
  private static final AtomicLong INPUT_BUFFERS = new AtomicLong();
  static {
    NativeDepsLoader.loadNativeDeps();
    System.load(System.getProperty("com.nvidia.rapids.lshf.library"));
    Runtime.getRuntime().addShutdownHook(new Thread(() -> System.err.println(
        "LSHF_COUNTS encode=" + ENCODE.get() + " decode=" + DECODE.get()
            + " inputBuffers=" + INPUT_BUFFERS.get()), "lshf-counters"));
  }

  public static boolean supports(DType type) {
    switch (type.getTypeId()) {
      case INT8: case INT16: case INT32: case INT64: case BOOL8:
      case TIMESTAMP_DAYS: case TIMESTAMP_MICROSECONDS:
      case DECIMAL32: case DECIMAL64: case DECIMAL128:
      case FLOAT32: case FLOAT64: case STRING:
        return true;
      default:
        return false;
    }
  }

  public static DeviceMemoryBuffer[] splitAndEncodeShuffleToDevice(Table table, int... splits) {
    if (ENCODE.getAndIncrement() == 0) {
      verifyAllocator();
      System.err.println("LSHF_ENCODE_FIRST rows=" + table.getRowCount());
    }
    long[] values = splitAndEncodeShuffleNative(table.getNativeView(), splits);
    DeviceMemoryBuffer[] result = new DeviceMemoryBuffer[2];
    boolean success = false;
    try {
      result[0] = DeviceMemoryBuffer.fromRmm(values[0], values[1], values[2]);
      result[1] = DeviceMemoryBuffer.fromRmm(values[3], values[4], values[5]);
      success = true;
      return result;
    } finally {
      if (!success) {
        for (int i = 0; i < 2; ++i) {
          if (result[i] != null) { result[i].close(); }
          else { closeBuffer(values[i * 3 + 2]); }
        }
      }
    }
  }

  public static Table decodeLshfDeviceBuffers(DeviceMemoryBuffer[] buffers, DType[] types) {
    if (DECODE.getAndIncrement() == 0) {
      System.err.println("LSHF_DECODE_FIRST buffers=" + buffers.length);
    }
    INPUT_BUFFERS.addAndGet(buffers.length);
    long[] addresses = new long[buffers.length];
    long[] lengths = new long[buffers.length];
    int[] ids = new int[types.length];
    int[] scales = new int[types.length];
    for (int i = 0; i < buffers.length; ++i) {
      addresses[i] = buffers[i].getAddress();
      lengths[i] = buffers[i].getLength();
    }
    for (int i = 0; i < types.length; ++i) {
      ids[i] = types[i].getTypeId().getNativeId();
      scales[i] = types[i].getScale();
    }
    return new Table(decodeLshfDeviceBuffersNative(addresses, lengths, ids, scales));
  }

  public static native long[] roundTripSliceNative(long table, int start, int end);
  private static native void verifyAllocator();
  private static native void closeBuffer(long buffer);
  private static native long[] splitAndEncodeShuffleNative(long table, int[] splits);
  private static native long[] decodeLshfDeviceBuffersNative(
      long[] addresses, long[] lengths, int[] types, int[] scales);
  private LshfNative() {}
}
