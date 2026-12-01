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

import ai.rapids.cudf.CloseableArray;
import ai.rapids.cudf.DeviceMemoryBuffer;
import com.nvidia.spark.rapids.format.BufferMeta;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongFunction;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.ClassWriter;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;

/** Bounded shared allocations for the frozen LZ4 decoder's output buffers. */
public final class ShuffleDecodeArenaProbe {
  static final String TARGET = "com/nvidia/spark/rapids/BatchedNvcompLZ4Decompressor";
  static final String METHOD = "$anonfun$allocateOutputBuffers$1";
  static final String DESCRIPTOR = "([Lcom/nvidia/spark/rapids/format/BufferMeta;)"
      + "[Lai/rapids/cudf/DeviceMemoryBuffer;";
  private static final String SELF = "com/nvidia/spark/rapids/experiments/ShuffleDecodeArenaProbe";
  private static final long ALIGNMENT = 256;
  private static final AtomicBoolean FIRST = new AtomicBoolean();
  private static final AtomicBoolean SHARED = new AtomicBoolean();
  private static final LongAdder CALLS = new LongAdder();
  private static final LongAdder BUFFERS = new LongAdder();
  private static final LongAdder ALLOCATIONS = new LongAdder();
  private static final LongAdder NANOS = new LongAdder();
  private static volatile long limit;
  static volatile boolean transformed;

  public static void premain(String arguments, Instrumentation instrumentation) {
    String[] parts = arguments.split(",", -1);
    if (parts.length != 2 || !(parts[0].equals("control") || parts[0].equals("arena"))) {
      throw new IllegalArgumentException("Expected control|arena,maximum-allocation-bytes");
    }
    limit = Long.parseLong(parts[1]);
    if (limit < ALIGNMENT || limit % ALIGNMENT != 0) {
      throw new IllegalArgumentException("Allocation bound must be a positive multiple of 256");
    }
    boolean arena = parts[0].equals("arena");
    instrumentation.addTransformer(new ClassFileTransformer() {
      @Override
      public byte[] transform(ClassLoader loader, String name, Class<?> type,
          ProtectionDomain domain, byte[] bytes) {
        if (!TARGET.equals(name)) { return null; }
        byte[] result = transformClass(bytes, arena);
        transformed = result.length != 0;
        System.err.println("SHUFFLE_DECODE_ARENA_TRANSFORM mode=" + parts[0]
            + " matched=" + transformed);
        return result;
      }
    });
    Runtime.getRuntime().addShutdownHook(new Thread(() ->
        System.err.println("SHUFFLE_DECODE_ARENA_COUNTS calls=" + CALLS.sum()
            + " buffers=" + BUFFERS.sum() + " allocations=" + ALLOCATIONS.sum()
            + " allocation_ns=" + NANOS.sum()), "shuffle-decode-arena-counts"));
  }

  static byte[] transformClass(byte[] bytes, boolean arena) {
    ClassReader reader = new ClassReader(bytes);
    ClassWriter writer = new ClassWriter(reader, 0);
    int[] matches = {0};
    reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
      @Override
      public MethodVisitor visitMethod(int access, String name, String descriptor,
          String signature, String[] exceptions) {
        MethodVisitor output = super.visitMethod(access, name, descriptor, signature, exceptions);
        if (METHOD.equals(name) && DESCRIPTOR.equals(descriptor)
            && (access & Opcodes.ACC_STATIC) != 0) {
          matches[0]++;
          if (arena) {
            output.visitCode();
            output.visitVarInsn(Opcodes.ALOAD, 0);
            output.visitMethodInsn(Opcodes.INVOKESTATIC, SELF, "allocate", DESCRIPTOR, false);
            output.visitInsn(Opcodes.ARETURN);
            output.visitMaxs(1, 1);
            output.visitEnd();
            return null;
          }
        }
        return output;
      }
    }, 0);
    // Invalid bytecode rejects an incompatible artifact rather than silently dropping the probe.
    return matches[0] == 1 ? writer.toByteArray() : new byte[0];
  }

  static final class Group {
    final int start;
    final int end;
    final long bytes;
    Group(int start, int end, long bytes) {
      this.start = start;
      this.end = end;
      this.bytes = bytes;
    }
  }

  static long aligned(long size) {
    if (size < 0 || size > Long.MAX_VALUE - ALIGNMENT + 1) {
      throw new IllegalArgumentException("Invalid decoded buffer size " + size);
    }
    return (size + ALIGNMENT - 1) & -ALIGNMENT;
  }

  static List<Group> groups(long[] sizes, long bound) {
    if (bound < ALIGNMENT || bound % ALIGNMENT != 0) {
      throw new IllegalArgumentException("Invalid allocation bound");
    }
    for (long size : sizes) { aligned(size); }
    List<Group> result = new ArrayList<>();
    int start = 0;
    while (start < sizes.length) {
      if (sizes[start] == 0 || sizes[start] > bound) {
        result.add(new Group(start, start + 1, sizes[start]));
        start++;
        continue;
      }
      int end = start;
      long bytes = 0;
      while (end < sizes.length && sizes[end] > 0) {
        long next = aligned(sizes[end]);
        if (next > bound - bytes) { break; }
        bytes += next;
        end++;
      }
      result.add(new Group(start, end, bytes));
      start = end;
    }
    return result;
  }

  static DeviceMemoryBuffer[] allocateBuffers(long[] sizes, long bound,
      LongFunction<DeviceMemoryBuffer> allocator) {
    List<Group> plan = groups(sizes, bound);
    try (CloseableArray<DeviceMemoryBuffer> output =
        CloseableArray.wrap(new DeviceMemoryBuffer[sizes.length])) {
      for (Group group : plan) {
        if (group.end == group.start + 1) {
          output.set(group.start, allocator.apply(sizes[group.start]));
        } else {
          try (DeviceMemoryBuffer backing = allocator.apply(group.bytes)) {
            long offset = 0;
            for (int i = group.start; i < group.end; i++) {
              output.set(i, backing.slice(offset, sizes[i]));
              offset += aligned(sizes[i]);
            }
            if (SHARED.compareAndSet(false, true)) {
              System.err.println("SHUFFLE_DECODE_ARENA_SHARED buffers=" + (group.end - group.start)
                  + " bytes=" + group.bytes);
            }
          }
        }
      }
      ALLOCATIONS.add(plan.size());
      return output.release();
    }
  }

  public static DeviceMemoryBuffer[] allocate(BufferMeta[] metas) {
    long[] sizes = new long[metas.length];
    for (int i = 0; i < metas.length; i++) { sizes[i] = metas[i].uncompressedSize(); }
    long start = System.nanoTime();
    DeviceMemoryBuffer[] result = allocateBuffers(sizes, limit, DeviceMemoryBuffer::allocate);
    NANOS.add(System.nanoTime() - start);
    CALLS.increment();
    BUFFERS.add(metas.length);
    if (FIRST.compareAndSet(false, true)) {
      System.err.println("SHUFFLE_DECODE_ARENA_EXECUTED buffers=" + metas.length
          + " bound=" + limit);
    }
    return result;
  }

  public static long[] counters() {
    return new long[] {CALLS.sum(), BUFFERS.sum(), ALLOCATIONS.sum(), NANOS.sum()};
  }
  private ShuffleDecodeArenaProbe() {}
}
