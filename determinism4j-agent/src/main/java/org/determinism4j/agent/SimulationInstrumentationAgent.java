/*
 * Copyright 2026-2026 the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.determinism4j.agent;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.lang.instrument.ClassFileTransformer;
import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.ProtectionDomain;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import java.util.jar.JarOutputStream;
import org.determinism4j.bootstrap.DelayedTask;
import org.determinism4j.bootstrap.SimulationClock;
import org.determinism4j.bootstrap.SimulationRandom;
import org.determinism4j.bootstrap.SimulationThreads;
import org.determinism4j.bootstrap.SimulationTime;
import org.determinism4j.sim.AgentSimulation;
import org.objectweb.asm.ClassReader;
import org.objectweb.asm.ClassVisitor;
import org.objectweb.asm.ClassWriter;
import org.objectweb.asm.MethodVisitor;
import org.objectweb.asm.Opcodes;
import org.objectweb.asm.Type;
import org.objectweb.asm.commons.AdviceAdapter;
import org.objectweb.asm.commons.GeneratorAdapter;
import org.objectweb.asm.commons.Method;
import org.objectweb.asm.util.Textifier;
import org.objectweb.asm.util.TraceClassVisitor;

public class SimulationInstrumentationAgent implements ClassFileTransformer {

  private static List<String> skipClasses;
  private static String targetMainClass;

  public static void premain(String agentArgs, Instrumentation inst) {
    try {
      String rawCommand =
          (agentArgs != null && !agentArgs.isBlank())
              ? agentArgs.trim()
              : System.getProperty("sun.java.command", "").split("\\s+")[0];
      targetMainClass = rawCommand.isEmpty() ? null : rawCommand.replace('.', '/');
      // Create a temporary JAR file
      File tempJarFile = File.createTempFile("bootstrapClass", ".jar");
      tempJarFile.deleteOnExit(); // Ensure the temporary file is deleted on exit

      try (JarOutputStream jos = new JarOutputStream(new FileOutputStream(tempJarFile))) {
        // Add the class file to the JAR
        String entryName =
            SimulationTime.class.getCanonicalName().replace(".", "/") + ".class"; // Full class path
        JarEntry entry = new JarEntry(entryName);
        jos.putNextEntry(entry);
        try (InputStream in =
            SimulationTime.class.getResourceAsStream(
                "/" + SimulationTime.class.getCanonicalName().replace(".", "/") + ".class")) {
          Objects.requireNonNull(in).transferTo(jos);
        }
        jos.closeEntry();
        entryName =
            SimulationClock.class.getCanonicalName().replace(".", "/")
                + ".class"; // Full class path
        entry = new JarEntry(entryName);
        jos.putNextEntry(entry);
        try (InputStream in =
            SimulationClock.class.getResourceAsStream(
                "/" + SimulationClock.class.getCanonicalName().replace(".", "/") + ".class")) {
          Objects.requireNonNull(in).transferTo(jos);
        }
        jos.closeEntry();
        entryName =
            SimulationRandom.class.getCanonicalName().replace(".", "/")
                + ".class"; // Full class path
        entry = new JarEntry(entryName);
        jos.putNextEntry(entry);
        try (InputStream in =
            SimulationRandom.class.getResourceAsStream(
                "/" + SimulationRandom.class.getCanonicalName().replace(".", "/") + ".class")) {
          Objects.requireNonNull(in).transferTo(jos);
        }
        jos.closeEntry();
        entryName =
            SimulationThreads.class.getCanonicalName().replace(".", "/")
                + ".class"; // Full class path
        entry = new JarEntry(entryName);
        jos.putNextEntry(entry);
        try (InputStream in =
            SimulationThreads.class.getResourceAsStream(
                "/" + SimulationThreads.class.getCanonicalName().replace(".", "/") + ".class")) {
          Objects.requireNonNull(in).transferTo(jos);
        }
        jos.closeEntry();
        entryName =
            DelayedTask.class.getCanonicalName().replace(".", "/") + ".class"; // Full class path
        entry = new JarEntry(entryName);
        jos.putNextEntry(entry);
        try (InputStream in =
            DelayedTask.class.getResourceAsStream(
                "/" + DelayedTask.class.getCanonicalName().replace(".", "/") + ".class")) {
          Objects.requireNonNull(in).transferTo(jos);
        }
        jos.closeEntry();
      }

      String skipClassString = System.getProperty("skipClasses", "");
      skipClasses = Arrays.asList(skipClassString.replace(".", "/").split(","));
      // Add the temporary JAR to the bootstrap classloader's search path
      inst.appendToBootstrapClassLoaderSearch(new JarFile(tempJarFile));
      System.out.println("BootstrapClass added to bootstrap classloader search path.");

    } catch (Exception e) {
      e.printStackTrace();
    }

    inst.addTransformer(new SimulationInstrumentationAgent(), true);
    for (Class<?> clazz : inst.getAllLoadedClasses()) {
      if (inst.isModifiableClass(clazz)) {
        try {
          inst.retransformClasses(clazz);
        } catch (Exception e) {
          e.printStackTrace();
        }
      }
    }
    if (!System.getProperties().contains("skipSimulationLoop")) {
      Thread simulationLoop = Thread.ofPlatform().unstarted(AgentSimulation::main);
      simulationLoop.setDaemon(true);
      simulationLoop.start();
    }
  }

  public static void agentmain(String agentArgs, Instrumentation inst) {
    premain(agentArgs, inst);
  }

  @Override
  public byte[] transform(
      Module module,
      ClassLoader loader,
      String className,
      Class<?> classBeingRedefined,
      ProtectionDomain protectionDomain,
      byte[] classfileBuffer) {

    ClassReader cr = new ClassReader(classfileBuffer);
    ClassWriter cw = new CachingComputeClassWriter(ClassWriter.COMPUTE_FRAMES);
    ClassVisitor cv = cw;

    // For debugging purposes
    if (System.getProperty("debugBytecode") != null) {
      if (System.getProperty("debugBytecode").replace(".", "/").equals(className)) {
        System.err.println("Adding TraceClassVisitor for " + className);

        PrintWriter pw = new PrintWriter(System.err);
        cv = new TraceClassVisitor(cw, new Textifier(), pw);
      }
    }
    SimulationInstrumenatorVisitor simulationInstrumenatorVisitor =
        new SimulationInstrumenatorVisitor(cv, targetMainClass);
    cr.accept(simulationInstrumenatorVisitor, ClassReader.EXPAND_FRAMES);
    // For debugging purposes
    if (System.getProperties().containsKey("debugClassLoader")) {
      if ("all".equals(System.getProperty("debugClassLoader"))
          || !simulationInstrumenatorVisitor.getChanges().isEmpty()
          || className.startsWith("org/determinism")) {
        System.err.println(
            simulationInstrumenatorVisitor.getClassName()
                + ": "
                + simulationInstrumenatorVisitor.getChanges());
      }
    }
    byte[] out = cw.toByteArray();
    if (System.getProperty("debugClass") != null) {
      String debugClass = System.getProperty("debugClass");
      if (debugClass.replace(".", "/").equals(className)) {
        try {
          String fileName = className.substring(className.lastIndexOf("/") + 1) + ".class";
          Path filePath = Path.of(fileName);
          System.out.println("Writing class for debugging to " + filePath.toAbsolutePath());
          Files.write(filePath, out);
        } catch (IOException e) {
          e.printStackTrace();
        }
      }
    }
    return out;
  }

  public static class SimulationInstrumenatorVisitor extends ClassVisitor {

    public static final Type TIME_CLASS =
        Type.getObjectType(SimulationTime.class.getName().replace('.', '/'));
    public static final Type SIM_THREADS_CLASS =
        Type.getObjectType(SimulationThreads.class.getName().replace('.', '/'));
    public static final Type THREAD_CLASS =
        Type.getObjectType(Thread.class.getName().replace('.', '/'));
    public static final Type OF_VIRTUAL_CLASS =
        Type.getObjectType(Thread.Builder.OfVirtual.class.getName().replace('.', '/'));
    public static final Type EXECUTORS_CLASS =
        Type.getObjectType(Executors.class.getName().replace('.', '/'));
    private final Method ofVirtual;
    private final Method factory;
    private final Method onCurrentMillis;
    private final Method onInstantNow;
    private final Method getClock;
    private final Method onNanoTime;
    private final Method schedule;
    private final Method afterYieldHook;
    private final Method getRandom;
    private final Method vThreadScheduler;
    private final Method executorService;
    private String className = "";
    private final List<String> changes = new ArrayList<>();

    private String targetMainClass;
    private boolean foundMain = false;
    private int mainAccess;
    private String mainDescriptor;

    public String getClassName() {
      return className;
    }

    public List<String> getChanges() {
      return changes;
    }

    public SimulationInstrumenatorVisitor(ClassVisitor cv, String targetMainClass) {
      super(Opcodes.ASM9, cv);
      this.targetMainClass = targetMainClass;
      try {

        onCurrentMillis =
            Method.getMethod(SimulationTime.class.getDeclaredMethod("onCurrentTimeMillis"));
        onNanoTime = Method.getMethod(SimulationTime.class.getDeclaredMethod("onNanoTime"));
        ofVirtual = Method.getMethod(Thread.class.getDeclaredMethod("ofVirtual"));
        factory = Method.getMethod(Thread.Builder.class.getDeclaredMethod("factory"));
        onInstantNow = Method.getMethod(SimulationTime.class.getDeclaredMethod("onInstantNow"));
        getClock = Method.getMethod(SimulationTime.class.getDeclaredMethod("getClock"));
        getRandom = Method.getMethod(SimulationRandom.class.getDeclaredMethod("getRandom"));
        vThreadScheduler =
            Method.getMethod(SimulationThreads.class.getDeclaredMethod("vThreadScheduler"));
        executorService =
            Method.getMethod(Executors.class.getDeclaredMethod("newVirtualThreadPerTaskExecutor"));
        schedule =
            Method.getMethod(
                SimulationThreads.class.getDeclaredMethod(
                    "schedule", Runnable.class, long.class, TimeUnit.class));
        afterYieldHook =
            Method.getMethod(
                SimulationThreads.class.getDeclaredMethod("afterYieldHook", Object.class));
      } catch (NoSuchMethodException e) {
        throw new RuntimeException(e);
      }
    }

    @Override
    public void visit(
        int version,
        int access,
        String name,
        String signature,
        String superName,
        String[] interfaces) {
      this.className = name;
      super.visit(version, access, name, signature, superName, interfaces);
    }

    @Override
    public MethodVisitor visitMethod(
        int access, String name, String descriptor, String signature, String[] exceptions) {
      if (className.equals("org/determinism4j/bootstrap/SimulationRandom")
          || className.equals("org/determinism4j/bootstrap/SimulationTime")
          || className.equals("org/determinism4j/bootstrap/SimulationThreads")
          || skipClasses.contains(className)) {
        //        System.out.println("Skipping instrumentation of " + className);
        return super.visitMethod(access, name, descriptor, signature, exceptions);
      }
      // Intercept main method if this is the target main class
      boolean isTargetMain =
          className.equals(targetMainClass)
              && "main".equals(name)
              && ("([Ljava/lang/String;)V".equals(descriptor) || "()V".equals(descriptor));

      MethodVisitor mv;
      if (isTargetMain) {
        foundMain = true;
        mainAccess = access;
        mainDescriptor = descriptor;
        changes.add("wrap-main-vthread");
        mv =
            super.visitMethod(
                (access & ~Opcodes.ACC_PUBLIC & ~Opcodes.ACC_PROTECTED) | Opcodes.ACC_PRIVATE,
                "$originalMain",
                descriptor,
                signature,
                exceptions);
      } else {
        mv = super.visitMethod(access, name, descriptor, signature, exceptions);
      }
      // Prevent VirtualThread-unblocker thread from being started
      if ("java/lang/VirtualThread".equals(className) && "<clinit>".equals(name)) {
        // Return a visitor to modify the static block of the VirtualThread class
        return new MethodVisitor(Opcodes.ASM9, mv) {

          @Override
          public void visitMethodInsn(
              int opcode, String owner, String name, String descriptor, boolean isInterface) {
            // Intercept any call to Thread.start()
            if (opcode == Opcodes.INVOKEVIRTUAL
                && "java/lang/Thread".equals(owner)
                && "start".equals(name)
                && "()V".equals(descriptor)) {

              super.visitInsn(Opcodes.POP);
              changes.add("stop-unblocker");
              return; // Skip visiting the actual instruction
            }

            super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
          }
        };
      }
      if ("java/lang/ThreadBuilders$VirtualThreadBuilder".equals(className)
          && "<init>".equals(name)
          && "()V".equals(descriptor)) {
        return new AdviceAdapter(Opcodes.ASM9, mv, access, name, descriptor) {
          @Override
          //          protected void onMethodExit(int opcode) {
          protected void onMethodEnter() {
            // Ensure the constructor executes successfully before injecting field injection
            loadThis();
            invokeStatic(SIM_THREADS_CLASS, vThreadScheduler);

            mv.visitFieldInsn(
                Opcodes.PUTFIELD,
                "java/lang/ThreadBuilders$VirtualThreadBuilder",
                "scheduler",
                "Ljava/util/concurrent/Executor;");
            changes.add("vthread-scheduler-field");
          }
        };
      }
      return new GeneratorAdapter(Opcodes.ASM9, mv, access, name, descriptor) {
        private boolean replacingRandom;

        // Remove new Random()
        @Override
        public void visitTypeInsn(int opcode, String type) {
          if (opcode == Opcodes.NEW && type.equals("java/util/Random")) {
            replacingRandom = true;
            return;
          }

          super.visitTypeInsn(opcode, type);
        }

        // Remove new Random()
        @Override
        public void visitInsn(int opcode) {
          if (replacingRandom && opcode == Opcodes.DUP) {
            return;
          }
          super.visitInsn(opcode);
        }

        @Override
        public void visitMethodInsn(
            int opcode, String owner, String name, String descriptor, boolean isInterface) {
          if ("java/lang/System".equals(owner) && "nanoTime".equals(name)) {
            invokeStatic(TIME_CLASS, onNanoTime);
            changes.add("sys-nano-time");
          } else if ("java/lang/System".equals(owner) && "currentTimeMillis".equals(name)) {
            invokeStatic(TIME_CLASS, onCurrentMillis);
            changes.add("sys-current-time");
          } else if ("java/time/Instant".equals(owner) && "now".equals(name)) {
            invokeStatic(TIME_CLASS, onInstantNow);
            changes.add("instant-now");
          } else if ("java/time/Clock".equals(owner)
              && ("systemDefaultZone".equals(name) || "systemUTC".equals(name))) {
            invokeStatic(TIME_CLASS, getClock);
            changes.add("clock");
          } else if ("java/lang/VirtualThread$DelayedTaskSchedulers".equals(owner)
              && "schedule".equals(name)) {
            invokeStatic(SIM_THREADS_CLASS, schedule);
            changes.add("vthread-schedule-call");
          } else if ("java/lang/VirtualThread".equals(owner) && "afterYield".equals(name)) {
            super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
            loadThis();
            invokeStatic(SIM_THREADS_CLASS, afterYieldHook);
            changes.add("after-yield-hook");
          } else if (opcode == Opcodes.INVOKESTATIC
              && owner.equals("java/util/concurrent/ThreadLocalRandom")
              && name.equals("current")) {
            super.visitFieldInsn(
                Opcodes.GETSTATIC,
                "org/determinism4j/bootstrap/SimulationRandom",
                "RANDOM",
                "Ljava/util/Random;");
            changes.add("thread-local-rand");
          } else if (opcode == Opcodes.INVOKEVIRTUAL
              && owner.equals("java/util/concurrent/ThreadLocalRandom")) {
            super.visitMethodInsn(opcode, "java/util/Random", name, descriptor, isInterface);
          } else if (replacingRandom
              && opcode == Opcodes.INVOKESPECIAL
              && owner.equals("java/util/Random")
              && name.equals("<init>")) {
            // Remove constructor args Random(long seed)
            Type[] args = Type.getArgumentTypes(descriptor);
            for (int i = args.length - 1; i >= 0; i--) {
              if (args[i].getSize() == 2) {
                pop2();
              } else {
                pop();
              }
            }
            // replace with our single instance of random
            invokeStatic(Type.getType(SimulationRandom.class), getRandom);
            replacingRandom = false;
            changes.add("random");
          } else if ("java/util/concurrent/Executors".equals(owner)
              && "defaultThreadFactory".equals(name)) {
            // Replace with: Thread.ofVirtual().factory()
            invokeStatic(THREAD_CLASS, ofVirtual);
            invokeInterface(OF_VIRTUAL_CLASS, factory);
            changes.add("default-thread-factory");
          } else if (owner.equals("java/util/concurrent/CompletableFuture")
              && "defaultExecutor".equals(name)) {
            super.pop(); // Pop the CompletableFuture instance
            invokeStatic(EXECUTORS_CLASS, executorService);
            changes.add("complet-future-default-exec");
          } else if (owner.equals("java/util/concurrent/CompletableFuture")
              && name.equals("supplyAsync")
              && descriptor.equals(
                  "(Ljava/util/function/Supplier;)Ljava/util/concurrent/CompletableFuture;")) {
            invokeStatic(EXECUTORS_CLASS, executorService);
            String newDescriptor =
                "(Ljava/util/function/Supplier;Ljava/util/concurrent/Executor;)Ljava/util/concurrent/CompletableFuture;";
            super.visitMethodInsn(opcode, owner, name, newDescriptor, isInterface);
          } else if (owner.equals("java/util/concurrent/CompletableFuture")
              && name.equals("runAsync")
              && descriptor.equals(
                  "(Ljava/lang/Runnable;)Ljava/util/concurrent/CompletableFuture;")) {
            invokeStatic(EXECUTORS_CLASS, executorService);
            String newDescriptor =
                "(Ljava/lang/Runnable;Ljava/util/concurrent/Executor;)Ljava/util/concurrent/CompletableFuture;";
            super.visitMethodInsn(opcode, owner, name, newDescriptor, isInterface);
          } else {
            super.visitMethodInsn(opcode, owner, name, descriptor, isInterface);
          }
        }

        @Override
        public void visitEnd() {
          if (foundMain) {
            System.out.println("Wrapping main method in " + targetMainClass);
            copyTemplateMethods(selectTemplateClass());
            targetMainClass = "";
            foundMain = false;
          }
          super.visitEnd();
        }

        private Class<?> selectTemplateClass() {
          boolean isStatic = (mainAccess & Opcodes.ACC_STATIC) != 0;
          boolean hasArgs = "([Ljava/lang/String;)V".equals(mainDescriptor);

          if (isStatic) {
            return hasArgs ? MainTemplates.StaticWithArgs.class : MainTemplates.StaticNoArgs.class;
          } else {
            return hasArgs
                ? MainTemplates.InstanceWithArgs.class
                : MainTemplates.InstanceNoArgs.class;
          }
        }

        private void copyTemplateMethods(Class<?> templateClass) {
          String templateResource = "/" + Type.getInternalName(templateClass) + ".class";
          org.objectweb.asm.commons.Remapper remapper =
              new org.objectweb.asm.commons.SimpleRemapper(
                  Type.getInternalName(templateClass), className);

          try (InputStream is = templateClass.getResourceAsStream(templateResource)) {
            if (is == null) {
              throw new IllegalStateException(
                  "Could not load template bytecode: " + templateResource);
            }

            ClassReader templateReader = new ClassReader(is);
            templateReader.accept(
                new ClassVisitor(Opcodes.ASM9) {
                  @Override
                  public MethodVisitor visitMethod(
                      int access, String name, String desc, String sig, String[] exceptions) {
                    if ("<init>".equals(name) || "$originalMain".equals(name)) {
                      return null;
                    }

                    int effectiveAccess = "main".equals(name) ? mainAccess : access;
                    // Call super.visitMethod so the copied template methods bypass
                    // SimulationInstrumenatorVisitor's own method rewriting
                    MethodVisitor targetMv =
                        SimulationInstrumenatorVisitor.super.visitMethod(
                            effectiveAccess, name, desc, sig, exceptions);
                    return new org.objectweb.asm.commons.MethodRemapper(targetMv, remapper);
                  }
                },
                ClassReader.EXPAND_FRAMES);
          } catch (java.io.IOException e) {
            throw new RuntimeException("Failed to copy main wrapper template", e);
          }
        }
      };
    }
  }
}
