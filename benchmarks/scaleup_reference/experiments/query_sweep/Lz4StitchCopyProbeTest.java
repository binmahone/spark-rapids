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
  private static void direct(Cuda.Stream stream) {
    int[] sizes = {0, 1, 15, 16, 255, 256, 65535, 65536, 65537, 1048579};
    long[] src = new long[sizes.length], dst = new long[sizes.length], lengths = new long[sizes.length];
    try (CloseableArray<DeviceMemoryBuffer> inputs = CloseableArray.wrap(new DeviceMemoryBuffer[sizes.length]);
         CloseableArray<DeviceMemoryBuffer> outputs = CloseableArray.wrap(new DeviceMemoryBuffer[sizes.length])) {
      for (int i = 0; i < sizes.length; i++) {
        lengths[i] = sizes[i];
        inputs.set(i, DeviceMemoryBuffer.allocate(sizes[i] + 16, stream));
        outputs.set(i, DeviceMemoryBuffer.allocate(sizes[i] + 16, stream));
        src[i] = inputs.get(i).getAddress() + 3;
        dst[i] = outputs.get(i).getAddress() + 5;
        try (HostMemoryBuffer host = HostMemoryBuffer.allocate(sizes[i] + 16)) {
          for (int j = 0; j < sizes[i] + 16; j++) { host.setByte(j, (byte) 85); }
          outputs.get(i).copyFromHostBuffer(host, stream);
          for (int j = 0; j < sizes[i]; j++) { host.setByte(j + 3, value(i, j)); }
          inputs.get(i).copyFromHostBuffer(host, stream);
        }
      }
      Lz4StitchCopyProbe.copy(dst, src, lengths, stream);
      stream.sync();
      for (int i = 0; i < sizes.length; i++) {
        try (HostMemoryBuffer host = HostMemoryBuffer.allocate(sizes[i] + 16)) {
          host.copyFromDeviceBuffer(outputs.get(i), stream);
          verify(host, i, sizes[i], 5);
          for (int j = 0; j < sizes[i] + 16; j++) {
            if (j < 5 || j >= sizes[i] + 5) {
              if (host.getByte(j) != 85) { throw new AssertionError("Destination guard changed"); }
            }
          }
        }
      }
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
    Rmm.initialize(RmmAllocationMode.POOL, null, 256L << 20);
    try {
      long before = Rmm.getTotalBytesAllocated();
      Lz4StitchCopyProbe.copy(new long[0], new long[0], new long[0], Cuda.DEFAULT_STREAM);
      for (long[] invalid : new long[][] {new long[2], new long[] {-1}}) {
        boolean rejected = false;
        try { Lz4StitchCopyProbe.copy(new long[] {1}, new long[] {1}, invalid, Cuda.DEFAULT_STREAM); }
        catch (IllegalArgumentException expected) { rejected = true; }
        assert rejected;
      }
      direct(Cuda.DEFAULT_STREAM);
      try (Cuda.Stream stream = new Cuda.Stream(true)) {
        direct(stream);
        roundTrip(stream);
      }
      roundTrip(Cuda.DEFAULT_STREAM);
      assert Rmm.getTotalBytesAllocated() == before : "Device allocation leaked";
      System.out.println("STITCH_TESTS_PASSED disjoint copies, guards, invalid lengths, explicit streams, real LZ4 round trips and ownership");
    } finally {
      Rmm.shutdown();
    }
  }
  private Lz4StitchCopyProbeTest() {}
}
