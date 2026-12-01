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
 * Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES. All rights reserved.
 * Licensed under the Apache License, Version 2.0.
 */
package com.nvidia.spark.rapids.experiments;

import ai.rapids.cudf.BaseDeviceMemoryBuffer;
import ai.rapids.cudf.CloseableArray;
import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.DeviceMemoryBuffer;
import ai.rapids.cudf.HostMemoryBuffer;
import ai.rapids.cudf.Rmm;
import ai.rapids.cudf.RmmAllocationMode;
import ai.rapids.cudf.nvcomp.BatchedLZ4Compressor;
import ai.rapids.cudf.nvcomp.BatchedLZ4Decompressor;

/** Verifies real compressed bytes and disjoint unaligned copies on explicit streams. */
public final class Lz4StitchCopyProbeTest {
  private static byte value(int i, int j) {
    if (i % 2 == 0) { return (byte) (i * 17 + j / 31); }
    int mixed = j + i * 0x9e3779b9;
    mixed = (mixed ^ (mixed >>> 16)) * 0x7feb352d;
    mixed = (mixed ^ (mixed >>> 15)) * 0x846ca68b;
    return (byte) (mixed ^ (mixed >>> 16));
  }
  private static void verify(HostMemoryBuffer host, int ordinal, int size, int offset) {
    for (int j = 0; j < size; j++) {
      if (host.getByte(offset + j) != value(ordinal, j)) {
        throw new AssertionError("STITCH_COPY_BYTES buffer=" + ordinal + " byte=" + j);
      }
    }
  }
  private static void direct(Cuda.Stream stream, int sourceOffset, int destinationOffset) {
    int[] sizes = {0, 1, 15, 16, 255, 256, 65535, 65536, 65537, 1048579};
    long[] src = new long[sizes.length], dst = new long[sizes.length], lengths = new long[sizes.length];
    try (CloseableArray<DeviceMemoryBuffer> inputs = CloseableArray.wrap(new DeviceMemoryBuffer[sizes.length]);
         CloseableArray<DeviceMemoryBuffer> outputs = CloseableArray.wrap(new DeviceMemoryBuffer[sizes.length])) {
      for (int i = 0; i < sizes.length; i++) {
        lengths[i] = sizes[i];
        inputs.set(i, DeviceMemoryBuffer.allocate(sizes[i] + 16, stream));
        outputs.set(i, DeviceMemoryBuffer.allocate(sizes[i] + 16, stream));
        src[i] = inputs.get(i).getAddress() + sourceOffset;
        dst[i] = outputs.get(i).getAddress() + destinationOffset;
        try (HostMemoryBuffer host = HostMemoryBuffer.allocate(sizes[i] + 16)) {
          for (int j = 0; j < sizes[i] + 16; j++) { host.setByte(j, (byte) 85); }
          outputs.get(i).copyFromHostBuffer(host, stream);
          for (int j = 0; j < sizes[i]; j++) { host.setByte(j + sourceOffset, value(i, j)); }
          inputs.get(i).copyFromHostBuffer(host, stream);
        }
      }
      Lz4StitchCopyProbe.copy(dst, src, lengths, stream);
      stream.sync();
      for (int i = 0; i < sizes.length; i++) {
        try (HostMemoryBuffer host = HostMemoryBuffer.allocate(sizes[i] + 16)) {
          host.copyFromDeviceBuffer(outputs.get(i), stream);
          verify(host, i, sizes[i], destinationOffset);
          for (int j = 0; j < sizes[i] + 16; j++) {
            if (j < destinationOffset || j >= sizes[i] + destinationOffset) {
              if (host.getByte(j) != 85) { throw new AssertionError("Destination guard changed"); }
            }
          }
        }
      }
    }
  }
  private static void manyEntries(Cuda.Stream stream) {
    int count = 65539;
    long[] src = new long[count], dst = new long[count], lengths = new long[count];
    try (HostMemoryBuffer host = HostMemoryBuffer.allocate(count);
         DeviceMemoryBuffer input = DeviceMemoryBuffer.allocate(count, stream);
         DeviceMemoryBuffer output = DeviceMemoryBuffer.allocate(count, stream)) {
      for (int i = 0; i < count; i++) { host.setByte(i, (byte) 0); }
      output.copyFromHostBuffer(host, stream);
      for (int i = 0; i < count; i++) {
        host.setByte(i, value(3, i));
        src[i] = input.getAddress() + i;
        dst[i] = output.getAddress() + i;
        lengths[i] = 1;
      }
      input.copyFromHostBuffer(host, stream);
      Lz4StitchCopyProbe.copy(dst, src, lengths, stream);
      host.copyFromDeviceBuffer(output, stream);
      verify(host, 3, count, 0);
    }
  }
  private static void roundTrip(Cuda.Stream stream) {
    int count = 64;
    long beforeCalls = Lz4StitchCopyProbe.calls();
    try (CloseableArray<BaseDeviceMemoryBuffer> inputs = CloseableArray.wrap(new BaseDeviceMemoryBuffer[count]);
         CloseableArray<BaseDeviceMemoryBuffer> outputs = CloseableArray.wrap(new BaseDeviceMemoryBuffer[count])) {
      for (int i = 0; i < count; i++) {
        int size = i == count - 1 ? 1048579 : 65535 + i * 203;
        inputs.set(i, DeviceMemoryBuffer.allocate(size, stream));
        outputs.set(i, DeviceMemoryBuffer.allocate(size, stream));
        try (HostMemoryBuffer host = HostMemoryBuffer.allocate(size)) {
          for (int j = 0; j < size; j++) { host.setByte(j, value(i, j)); }
          inputs.get(i).copyFromHostBuffer(host, stream);
        }
      }
      try (CloseableArray<DeviceMemoryBuffer> compressed = CloseableArray.wrap(
          new BatchedLZ4Compressor(65536, 16L << 20).compress(inputs.release(), stream))) {
        assert Lz4StitchCopyProbe.transformed && Lz4StitchCopyProbe.calls() > beforeCalls;
        BatchedLZ4Decompressor.decompressAsync(65536, compressed.release(), outputs.getArray(), stream);
        stream.sync();
        for (int i = 0; i < count; i++) {
          int size = i == count - 1 ? 1048579 : 65535 + i * 203;
          try (HostMemoryBuffer host = HostMemoryBuffer.allocate(size)) {
            host.copyFromDeviceBuffer(outputs.get(i), stream);
            verify(host, i, size, 0);
          }
        }
      }
    }
  }
  public static void main(String[] arguments) {
    Cuda.setDevice(0);
    int allocation = arguments.length > 0 && arguments[0].equals("async")
        ? RmmAllocationMode.CUDA_ASYNC : RmmAllocationMode.POOL;
    Rmm.initialize(allocation, null, 256L << 20);
    try {
      long before = Rmm.getTotalBytesAllocated();
      Lz4StitchCopyProbe.copy(new long[0], new long[0], new long[0], Cuda.DEFAULT_STREAM);
      for (long[] invalid : new long[][] {new long[2], new long[] {-1}}) {
        boolean rejected = false;
        try { Lz4StitchCopyProbe.copy(new long[] {1}, new long[] {1}, invalid, Cuda.DEFAULT_STREAM); }
        catch (IllegalArgumentException expected) { rejected = true; }
        assert rejected;
      }
      direct(Cuda.DEFAULT_STREAM, 3, 5);
      direct(Cuda.DEFAULT_STREAM, 0, 0);
      try (Cuda.Stream stream = new Cuda.Stream(true)) {
        direct(stream, 3, 5);
        direct(stream, 0, 0);
        manyEntries(stream);
        roundTrip(stream);
      }
      roundTrip(Cuda.DEFAULT_STREAM);
      assert Rmm.getTotalBytesAllocated() == before : "Device allocation leaked";
      System.out.println("STITCH_TESTS_PASSED aligned/unaligned copies, guards, large copy counts, invalid lengths, explicit streams, real LZ4 round trips and ownership");
    } finally {
      Rmm.shutdown();
    }
  }
  private Lz4StitchCopyProbeTest() {}
}
