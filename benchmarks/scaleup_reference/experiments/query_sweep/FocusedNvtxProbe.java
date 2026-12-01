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

import ai.rapids.cudf.NvtxColor;
import ai.rapids.cudf.NvtxRange;
import ai.rapids.cudf.NvtxUniqueRange;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.security.ProtectionDomain;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.LongAdder;
import org.apache.xbean.asm9.ClassReader;
import org.apache.xbean.asm9.ClassVisitor;
import org.apache.xbean.asm9.ClassWriter;
import org.apache.xbean.asm9.MethodVisitor;
import org.apache.xbean.asm9.Opcodes;

/** Select stack ranges while retaining balanced push/pop behavior on each thread. */
public final class FocusedNvtxProbe {
  private static final String RANGE = "ai/rapids/cudf/NvtxRange";
  private static final String UNIQUE = "ai/rapids/cudf/NvtxUniqueRange";
  private static final String SELF = "com/nvidia/spark/rapids/experiments/FocusedNvtxProbe";
  private static final Set<String> SELECTED = new HashSet<>(Arrays.asList(
      "alloc output bufs", "batch compress", "batch decompress", "copy compressed buffers",
      "lz4 post process", "hash partition", "hash partition slice", "calculate part",
      "GpuCoalesceBatches concat", "GpuCoalesceBatches: collect", "ConcatAndConsumeAll",
      "RapidsShuffleIterator.next", "RapidsShuffleIterator.gotBatch"));
  private static final ThreadLocal<ArrayDeque<Boolean>> STACK =
      ThreadLocal.withInitial(ArrayDeque::new);
  private static final AtomicBoolean FIRST = new AtomicBoolean();
  private static final LongAdder KEPT = new LongAdder();
  private static volatile boolean rangeTransformed;
  private static volatile boolean uniqueTransformed;

  public static void premain(String arguments, Instrumentation instrumentation) {
    instrumentation.addTransformer(new ClassFileTransformer() {
      @Override
      public byte[] transform(ClassLoader loader, String name, Class<?> type,
          ProtectionDomain domain, byte[] bytes) {
        if (!RANGE.equals(name) && !UNIQUE.equals(name)) { return null; }
        ClassReader reader = new ClassReader(bytes);
        ClassWriter writer = new ClassWriter(reader, 0);
        int[] matches = {0};
        reader.accept(new ClassVisitor(Opcodes.ASM9, writer) {
          @Override
          public MethodVisitor visitMethod(int access, String method, String descriptor,
              String signature, String[] exceptions) {
            return new MethodVisitor(Opcodes.ASM9,
                super.visitMethod(access, method, descriptor, signature, exceptions)) {
              @Override
              public void visitMethodInsn(int opcode, String owner, String called,
                  String desc, boolean isInterface) {
                if (RANGE.equals(name) && owner.equals(RANGE) && opcode == Opcodes.INVOKESTATIC
                    && ((called.equals("push") && desc.equals("(Ljava/lang/String;I)V"))
                    || (called.equals("pop") && desc.equals("()V")))) {
                  matches[0]++;
                  super.visitMethodInsn(opcode, SELF, called, desc, false);
                } else if (UNIQUE.equals(name) && method.equals("<clinit>")
                    && owner.equals("java/lang/Boolean") && called.equals("getBoolean")
                    && desc.equals("(Ljava/lang/String;)Z")) {
                  matches[0]++;
                  super.visitInsn(Opcodes.POP);
                  super.visitInsn(Opcodes.ICONST_0);
                } else {
                  super.visitMethodInsn(opcode, owner, called, desc, isInterface);
                }
              }
            };
          }
        }, 0);
        boolean valid = matches[0] == (RANGE.equals(name) ? 4 : 1);
        if (RANGE.equals(name)) { rangeTransformed = valid; }
        else { uniqueTransformed = valid; }
        System.err.println("FOCUSED_NVTX_TRANSFORM class=" + name + " matched=" + valid);
        return valid ? writer.toByteArray() : new byte[0];
      }
    });
  }

  private static final class Native {
    static final Method PUSH = method("push", String.class, int.class);
    static final Method POP = method("pop");
    private static Method method(String name, Class<?>... types) {
      try {
        Method method = NvtxRange.class.getDeclaredMethod(name, types);
        method.setAccessible(true);
        return method;
      } catch (ReflectiveOperationException error) {
        throw new IllegalStateException(error);
      }
    }
  }

  private static void invoke(Method method, Object... arguments) {
    try {
      method.invoke(null, arguments);
    } catch (InvocationTargetException error) {
      Throwable cause = error.getCause();
      if (cause instanceof Error) { throw (Error) cause; }
      if (cause instanceof RuntimeException) { throw (RuntimeException) cause; }
      throw new IllegalStateException(cause);
    } catch (IllegalAccessException error) {
      throw new IllegalStateException(error);
    }
  }

  public static void push(String name, int color) {
    boolean selected = SELECTED.contains(name);
    if (selected) {
      invoke(Native.PUSH, name, color);
      KEPT.increment();
      if (FIRST.compareAndSet(false, true)) {
        System.err.println("FOCUSED_NVTX_SELECTED name=" + name);
      }
    }
    STACK.get().push(selected);
  }

  public static void pop() {
    if (STACK.get().pop()) { invoke(Native.POP); }
  }

  public static void main(String[] arguments) throws Exception {
    assert Boolean.getBoolean("ai.rapids.cudf.nvtx.enabled");
    try (NvtxRange outer = new NvtxRange("hash partition", NvtxColor.BLUE)) {
      try (NvtxRange ignored = new NvtxRange("unselected", NvtxColor.BLUE)) {
        try (NvtxRange selected = new NvtxRange("alloc output bufs", NvtxColor.BLUE)) {
          assert STACK.get().size() == 3;
        }
      }
    }
    NvtxRange.pushRange("unselected", NvtxColor.BLUE);
    NvtxRange.pushRange("batch compress", NvtxColor.BLUE);
    NvtxRange.popRange();
    NvtxRange.popRange();
    assert STACK.get().isEmpty() && KEPT.sum() == 3;
    Thread thread = new Thread(() -> {
      try (NvtxRange range = new NvtxRange("batch decompress", NvtxColor.BLUE)) {
        assert STACK.get().size() == 1;
      }
      assert STACK.get().isEmpty();
    });
    thread.setUncaughtExceptionHandler((t, error) -> Runtime.getRuntime().halt(2));
    thread.start();
    thread.join();
    assert STACK.get().isEmpty() && KEPT.sum() == 4;
    NvtxUniqueRange unique = new NvtxUniqueRange("unselected unique", NvtxColor.BLUE);
    unique.close();
    boolean rejected = false;
    try { unique.close(); } catch (IllegalStateException expected) { rejected = true; }
    assert rejected && rangeTransformed && uniqueTransformed;
    System.out.println("FOCUSED_NVTX_TESTS_PASSED nested selected/skipped ranges, static ranges, "
        + "thread isolation and unique-range close checks");
  }
}
