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
import com.nvidia.shaded.spark.com.google.flatbuffers.FlatBufferBuilder;
import com.nvidia.spark.rapids.BatchedNvcompLZ4Decompressor;
import com.nvidia.spark.rapids.TableCompressionCodecConfig;
import com.nvidia.spark.rapids.format.BufferMeta;
import java.io.ByteArrayOutputStream;
import java.io.InputStream;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;

/** Tests allocation ownership, actual decoder parity, and the frozen transformation contract. */
public final class ShuffleDecodeArenaProbeTest {
  private static void require(boolean value, String message) {
    if (!value) { throw new AssertionError(message); }
  }

  private static void hostTests() throws Exception {
    long[] sizes = {1, 255, 256, 257, 0, 2049};
    List<ShuffleDecodeArenaProbe.Group> groups = ShuffleDecodeArenaProbe.groups(sizes, 1024);
    require(groups.size() == 4, "Incorrect grouping or oversized handling");
    require(groups.get(0).end == 3 && groups.get(0).bytes == 768, "Alignment not preserved");
    require(groups.get(1).start == 3 && groups.get(1).bytes == 512, "Wrong group boundary");
    require(groups.get(3).bytes == 2049, "Oversized single buffer must retain its size");
    require(ShuffleDecodeArenaProbe.groups(new long[0], 1024).isEmpty(), "Empty input");
    for (long invalid : new long[] {-1, Long.MAX_VALUE}) {
      try {
        ShuffleDecodeArenaProbe.groups(new long[] {1, invalid}, 1024);
        throw new AssertionError("Invalid size accepted");
      } catch (IllegalArgumentException expected) { }
    }
    try (InputStream input = ShuffleDecodeArenaProbeTest.class.getClassLoader()
        .getResourceAsStream(ShuffleDecodeArenaProbe.TARGET + ".class")) {
      require(input != null, "Frozen decoder class missing");
      ByteArrayOutputStream bytes = new ByteArrayOutputStream();
      byte[] chunk = new byte[8192];
      int read;
      while ((read = input.read(chunk)) != -1) { bytes.write(chunk, 0, read); }
      for (boolean candidate : new boolean[] {false, true}) {
        byte[] transformed = ShuffleDecodeArenaProbe.transformClass(bytes.toByteArray(), candidate);
        require(transformed.length > 0, "Frozen call site not found");
        int[] calls = {0};
        new ClassReader(transformed).accept(new ClassVisitor(Opcodes.ASM9) {
          @Override
          public MethodVisitor visitMethod(int access, String name, String desc,
              String signature, String[] exceptions) {
            if (!name.equals(ShuffleDecodeArenaProbe.METHOD)) { return null; }
            return new MethodVisitor(Opcodes.ASM9) {
              @Override
              public void visitMethodInsn(int opcode, String owner, String method,
                  String descriptor, boolean itf) {
                if (owner.endsWith("/ShuffleDecodeArenaProbe") && method.equals("allocate")) {
                  calls[0]++;
                }
              }
            };
          }
        }, 0);
        require(calls[0] == (candidate ? 1 : 0), "Control/candidate dispatch incorrect");
      }
    }
    System.out.println("HOST_TESTS_PASSED grouping, overflow rejection, frozen bytecode dispatch");
  }

  private static byte value(int buffer, int offset) {
    return (byte) ((buffer * 71 + offset * 13 + offset / 29) & 255);
  }

  private static void verify(DeviceMemoryBuffer buffer, int ordinal, int size) {
    require(buffer.getLength() == size, "Output size changed");
    try (HostMemoryBuffer host = HostMemoryBuffer.allocate(size)) {
      host.copyFromDeviceBuffer(buffer);
      for (int j = 0; j < size; j++) {
        require(host.getByte(j) == value(ordinal, j), "DECODE_BYTES buffer=" + ordinal + " byte=" + j);
      }
    }
  }

  private static void gpuTests(boolean candidate) throws Exception {
    Cuda.setDevice(0);
    Rmm.initialize(RmmAllocationMode.POOL, null, 256L << 20);
    try {
      long before = Rmm.getTotalBytesAllocated();
      AtomicInteger calls = new AtomicInteger();
      try {
        ShuffleDecodeArenaProbe.allocateBuffers(new long[] {1, 1, 257}, 512, size -> {
          if (calls.incrementAndGet() == 2) { throw new IllegalStateException("Injected allocation failure"); }
          return DeviceMemoryBuffer.allocate(size);
        });
        throw new AssertionError("Allocation failure not exercised");
      } catch (IllegalStateException expected) {
        require(calls.get() == 2, "Failure did not follow a live shared allocation");
      }
      require(Rmm.getTotalBytesAllocated() == before, "Partial allocation leaked");
      try (CloseableArray<DeviceMemoryBuffer> outputs = CloseableArray.wrap(
          ShuffleDecodeArenaProbe.allocateBuffers(new long[] {0, 1, 257, 2049},
              1024, DeviceMemoryBuffer::allocate))) {
        require(outputs.get(0).getLength() == 0, "Empty buffer changed");
        require(outputs.get(2).getAddress() - outputs.get(1).getAddress() == 256,
            "Shared layout or alignment is incorrect");
      }
      int[] sizes = {1, 255, 256, 257, 65535, 65536, 65537, 1024 * 1024 + 3};
      BufferMeta[] metas = new BufferMeta[sizes.length];
      try (CloseableArray<BaseDeviceMemoryBuffer> inputs =
          CloseableArray.wrap(new BaseDeviceMemoryBuffer[sizes.length])) {
        for (int i = 0; i < sizes.length; i++) {
          inputs.set(i, DeviceMemoryBuffer.allocate(sizes[i]));
          try (HostMemoryBuffer host = HostMemoryBuffer.allocate(sizes[i])) {
            for (int j = 0; j < sizes[i]; j++) { host.setByte(j, value(i, j)); }
            inputs.get(i).copyFromHostBuffer(host);
          }
          FlatBufferBuilder builder = new FlatBufferBuilder();
          builder.finish(BufferMeta.createBufferMeta(builder, i, 0, sizes[i], 0));
          metas[i] = BufferMeta.getRootAsBufferMeta(builder.dataBuffer());
        }
        BatchedLZ4Compressor compressor = new BatchedLZ4Compressor(65536, 16L << 20);
        long allocationsBeforeDecode = ShuffleDecodeArenaProbe.counters()[2];
        try (CloseableArray<DeviceMemoryBuffer> compressed = CloseableArray.wrap(
            compressor.compress(inputs.release(), Cuda.DEFAULT_STREAM));
            BatchedNvcompLZ4Decompressor decoder = new BatchedNvcompLZ4Decompressor(
                16L << 20, new TableCompressionCodecConfig(65536, 65536), Cuda.DEFAULT_STREAM);
            CloseableArray<DeviceMemoryBuffer> outputs = CloseableArray.wrap(
                decoder.decompressAsync(compressed.getArray(), metas, Cuda.DEFAULT_STREAM))) {
          Cuda.DEFAULT_STREAM.sync();
          require(ShuffleDecodeArenaProbe.transformed, "Production decoder not transformed");
          for (int i = 0; i < sizes.length; i++) { verify(outputs.get(i), i, sizes[i]); }
          outputs.closeAt(0);
          outputs.closeAt(2);
          verify(outputs.get(1), 1, sizes[1]);
          if (candidate) {
            require(ShuffleDecodeArenaProbe.counters()[0] == 1, "Candidate was not executed");
            require(ShuffleDecodeArenaProbe.counters()[2] - allocationsBeforeDecode == 2,
                "The production decoder did not use the expected bounded shared allocations");
            require(outputs.get(3).getAddress() % 256 == 0, "Decoded slice is misaligned");
          }
        }
      }
      require(Rmm.getTotalBytesAllocated() == before, "Decode output or backing allocation leaked");
      System.out.println("GPU_TESTS_PASSED real LZ4 bytes, slice lifetime, partial failure, zero and oversized outputs");
    } finally {
      Rmm.shutdown();
    }
  }

  public static void main(String[] args) throws Exception {
    hostTests();
    if (args.length == 1 && args[0].equals("host")) { return; }
    if (args.length == 1 && args[0].equals("load")) {
      Class.forName(ShuffleDecodeArenaProbe.TARGET.replace('/', '.'), false,
          ShuffleDecodeArenaProbeTest.class.getClassLoader());
      require(ShuffleDecodeArenaProbe.transformed, "Agent did not transform the loaded decoder");
      System.out.println("JVM_LOAD_PASSED transformed decoder linkage; GPU execution not tested");
      return;
    }
    require(args.length == 1 && (args[0].equals("control") || args[0].equals("arena")),
        "Expected host|control|arena");
    gpuTests(args[0].equals("arena"));
  }
  private ShuffleDecodeArenaProbeTest() {}
}
