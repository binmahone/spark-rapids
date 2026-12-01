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
/* Copyright (c) 2026, NVIDIA CORPORATION & AFFILIATES.
 * Licensed under the Apache License, Version 2.0. */
package com.nvidia.spark.rapids;

import ai.rapids.cudf.*;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.List;

/** Full-value codec round trips, including real cuDF sliced views. */
public final class LshfNativeTest {
  private static int checked;
  private static void equal(Table expected, Table actual) {
    if (expected.getRowCount() != actual.getRowCount() ||
        expected.getNumberOfColumns() != actual.getNumberOfColumns()) {
      throw new AssertionError("Shape differs");
    }
    for (int c = 0; c < expected.getNumberOfColumns(); ++c) {
      try (HostColumnVector a = expected.getColumn(c).copyToHost();
           HostColumnVector b = actual.getColumn(c).copyToHost()) {
        if (!a.getType().equals(b.getType())) { throw new AssertionError("Type differs"); }
        for (int r = 0; r < expected.getRowCount(); ++r) {
          if (a.isNull(r) != b.isNull(r)) { throw new AssertionError("Null differs"); }
          if (a.isNull(r)) { continue; }
          Object x; Object y;
          switch (a.getType().getTypeId()) {
            case STRING: x = a.getJavaString(r); y = b.getJavaString(r); break;
            case INT16: x = a.getShort(r); y = b.getShort(r); break;
            case INT32: x = a.getInt(r); y = b.getInt(r); break;
            case INT64: x = a.getLong(r); y = b.getLong(r); break;
            case FLOAT64:
              x = Double.doubleToRawLongBits(a.getDouble(r));
              y = Double.doubleToRawLongBits(b.getDouble(r)); break;
            case DECIMAL32: case DECIMAL64: case DECIMAL128:
              x = a.getBigDecimal(r); y = b.getBigDecimal(r); break;
            default: throw new AssertionError("Unexpected test type " + a.getType());
          }
          if (!x.equals(y)) { throw new AssertionError("Value differs column=" + c +
              " row=" + r + " expected=" + x + " actual=" + y); }
        }
      }
    }
    ++checked;
  }

  private static void roundTrip(Table table, int[] splits) {
    DeviceMemoryBuffer[] encoded = LshfNative.splitAndEncodeShuffleToDevice(table, splits);
    List<DeviceMemoryBuffer> frames = new ArrayList<>();
    try (DeviceMemoryBuffer data = encoded[0]; DeviceMemoryBuffer offsets = encoded[1];
         HostMemoryBuffer host = HostMemoryBuffer.allocate(offsets.getLength())) {
      host.copyFromDeviceBuffer(offsets);
      long header = 28 + (table.getNumberOfColumns() + 7) / 8;
      for (int i = 0; i <= splits.length; ++i) {
        if (host.getLong(i * 8L) == host.getLong((i + 1L) * 8)) { continue; }
        long begin = host.getLong(i * 8L) + header;
        long end = host.getLong((i + 1L) * 8);
        DeviceMemoryBuffer frame = DeviceMemoryBuffer.allocate(end - begin);
        frames.add(frame);
        frame.copyFromDeviceBufferAsync(0, data, begin, end - begin, Cuda.DEFAULT_STREAM);
      }
      Cuda.DEFAULT_STREAM.sync();
      DType[] types = new DType[table.getNumberOfColumns()];
      for (int i = 0; i < types.length; ++i) { types[i] = table.getColumn(i).getType(); }
      try (Table result = LshfNative.decodeLshfDeviceBuffers(
          frames.toArray(new DeviceMemoryBuffer[0]), types)) { equal(table, result); }
    } finally {
      for (DeviceMemoryBuffer frame : frames) { frame.close(); }
    }
  }

  public static void main(String[] args) {
    Cuda.setDevice(0);
    int mode = args.length > 0 && args[0].equals("async") ?
        RmmAllocationMode.CUDA_ASYNC : RmmAllocationMode.POOL;
    Rmm.initialize(mode, null, 512L * 1024 * 1024);
    try {
      try (ColumnVector values = ColumnVector.fromShorts((short)10, (short)20,
               (short)30, (short)40, (short)50);
           ColumnVector expected = ColumnVector.fromShorts((short)20, (short)30);
           Table table = new Table(values); Table oracle = new Table(expected);
           Table actual = new Table(LshfNative.roundTripSliceNative(table.getNativeView(), 1, 3))) {
        equal(oracle, actual);
      }
      for (int n : new int[]{0, 1, 31, 32, 33, 255, 256, 257, 4097}) {
        String[] strings = new String[n]; Integer[] ints = new Integer[n];
        Short[] shorts = new Short[n]; Long[] longs = new Long[n];
        Double[] floats = new Double[n]; BigInteger[] decimals = new BigInteger[n];
        for (int i = 0; i < n; ++i) {
          if (i % 7 == 1) { continue; }
          strings[i] = i % 11 == 0 ? "" : "value-" + (i % 3);
          ints[i] = i % 2 == 0 ? Integer.MIN_VALUE + i : Integer.MAX_VALUE - i;
          shorts[i] = (short)(i - 2048);
          longs[i] = i % 2 == 0 ? Long.MIN_VALUE + i : Long.MAX_VALUE - i;
          floats[i] = new double[]{-0.0, 0.0, Double.NaN, Double.POSITIVE_INFINITY,
              Double.NEGATIVE_INFINITY, 0.125, 123.45}[i % 7];
          decimals[i] = new BigInteger("1234567890123456789012").add(BigInteger.valueOf(i));
        }
        try (ColumnVector c0 = ColumnVector.fromStrings(strings);
             ColumnVector c1 = ColumnVector.fromBoxedInts(ints);
             ColumnVector c2 = ColumnVector.fromBoxedShorts(shorts);
             ColumnVector c3 = ColumnVector.fromBoxedLongs(longs);
             ColumnVector c4 = ColumnVector.fromBoxedDoubles(floats);
             ColumnVector c5 = ColumnVector.decimalFromBigInt(-2, decimals);
             Table t = new Table(c0,c1,c2,c3,c4,c5)) {
          roundTrip(t, new int[]{});
          roundTrip(t, new int[]{0, n / 3, n / 3, n});
        }
      }
      Double[] dense = new Double[4097]; String[] nulls = new String[4097];
      for (int i = 0; i < dense.length; ++i) { dense[i] = (i % 100) / 100.0; }
      try (ColumnVector c0 = ColumnVector.fromBoxedDoubles(dense);
           ColumnVector c1 = ColumnVector.fromStrings(nulls); Table t = new Table(c0,c1)) {
        roundTrip(t, new int[]{17, 1024, 4096});
      }
      System.out.println("LSHF_ROUNDTRIP_PASSED cases=" + checked + " allocator=" + mode);
    } finally { Rmm.shutdown(); }
  }
}
