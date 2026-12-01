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

import ai.rapids.cudf.Cuda;
import ai.rapids.cudf.DeviceMemoryBuffer;
import ai.rapids.cudf.HostMemoryBuffer;
import ai.rapids.cudf.NativeDepsLoader;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.security.ProtectionDomain;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.ClassWriter;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;

/** Batches only the disjoint device copies used to stitch nvCOMP compressed chunks. */
public final class Lz4StitchCopyProbe {
  private static final String TARGET = "ai/rapids/cudf/nvcomp/BatchedCompressor";
  private static final String SELF = "com/nvidia/spark/rapids/experiments/Lz4StitchCopyProbe";
  private static final String COPY = "([J[J[JLai/rapids/cudf/Cuda$Stream;)V";
  private static final AtomicBoolean FIRST = new AtomicBoolean();
  private static final LongAdder CALLS = new LongAdder();
  private static volatile boolean batch;
  private static volatile boolean kernel;
  private static volatile String library;
  static volatile boolean transformed;

  public static void premain(String arguments, Instrumentation instrumentation) {
    String[] parts = arguments.split(",", 2);
    if (parts.length != 2 || !(parts[0].equals("control") || parts[0].equals("batch")
        || parts[0].equals("kernel"))) {
      throw new IllegalArgumentException("Expected control|batch|kernel,library");
    }
    batch = parts[0].equals("batch");
    kernel = parts[0].equals("kernel");
    library = parts[1];
    instrumentation.addTransformer(new ClassFileTransformer() {
      @Override
      public byte[] transform(ClassLoader loader, String name, Class<?> type,
          ProtectionDomain domain, byte[] bytes) {
        if (!TARGET.equals(name)) { return null; }
        ClassReader reader = new ClassReader(bytes);
        ClassWriter writer = new ClassWriter(reader, 0);
        int[] matches = {0};
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
          @Override
          public MethodVisitor visitMethod(int access, String method, String descriptor,
              String signature, String[] exceptions) {
            MethodVisitor output = super.visitMethod(access, method, descriptor, signature, exceptions);
            if (!method.equals("stitchOutput")) { return output; }
            return new MethodVisitor(Opcodes.ASM9, output) {
              @Override
              public void visitMethodInsn(int opcode, String owner, String called,
                  String desc, boolean isInterface) {
                if (opcode == Opcodes.INVOKESTATIC && owner.equals("ai/rapids/cudf/Cuda")
                    && called.equals("multiBufferCopyAsync") && desc.equals(COPY)) {
                  matches[0]++;
                  super.visitMethodInsn(opcode, SELF, "copy", desc, false);
                } else {
                  super.visitMethodInsn(opcode, owner, called, desc, isInterface);
                }
              }
            };
          }
        }, 0);
        transformed = matches[0] == 1;
        System.err.println("STITCH_COPY_TRANSFORM matched=" + transformed);
        return transformed ? writer.toByteArray() : new byte[0];
      }
    });
  }

  private static final class Native {
    static {
      NativeDepsLoader.loadNativeDeps();
      System.load(library);
    }
    static void ensureLoaded() {}
  }

  public static void copy(long[] destinations, long[] sources, long[] sizes, Cuda.Stream stream) {
    if (destinations == null || sources == null || sizes == null || stream == null
        || destinations.length != sources.length || sources.length != sizes.length) {
      throw new IllegalArgumentException("Copy array lengths and stream must be valid");
    }
    for (int i = 0; i < sizes.length; i++) {
      if (sizes[i] < 0 || (sizes[i] != 0 && (destinations[i] == 0 || sources[i] == 0))) {
        throw new IllegalArgumentException("Invalid device copy entry");
      }
    }
    if (sizes.length == 0) { return; }
    if (kernel) {
      Native.ensureLoaded();
      long arrayBytes = Math.multiplyExact((long) sizes.length, 8L);
      long metadataBytes = Math.multiplyExact(arrayBytes, 3L);
      try (HostMemoryBuffer host = HostMemoryBuffer.allocate(metadataBytes);
           DeviceMemoryBuffer metadata = DeviceMemoryBuffer.allocate(metadataBytes, stream)) {
        host.setLongs(0, destinations, 0, destinations.length);
        host.setLongs(arrayBytes, sources, 0, sources.length);
        host.setLongs(arrayBytes * 2, sizes, 0, sizes.length);
        metadata.copyFromHostBuffer(host, stream);
        copyKernel(metadata.getAddress(), sizes.length, stream.getStream());
      }
    } else if (batch) {
      Native.ensureLoaded();
      copyBatch(destinations, sources, sizes, stream.getStream());
    } else {
      Cuda.multiBufferCopyAsync(destinations, sources, sizes, stream);
    }
    CALLS.increment();
    if (FIRST.compareAndSet(false, true)) {
      System.err.println("STITCH_COPY_EXECUTED mode=" + (kernel ? "kernel" : batch ? "batch" : "control")
          + " copies=" + sizes.length);
    }
  }

  static long calls() { return CALLS.sum(); }
  private static native void copyBatch(long[] destinations, long[] sources, long[] sizes, long stream);
  private static native void copyKernel(long metadata, int count, long stream);
  private Lz4StitchCopyProbe() {}
}
