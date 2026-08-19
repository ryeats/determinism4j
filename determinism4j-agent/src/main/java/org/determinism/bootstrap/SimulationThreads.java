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
package org.determinism.bootstrap;

import java.util.ArrayList;
import java.util.LinkedList;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.TimeUnit;

import static java.lang.Thread.State.BLOCKED;
import static java.lang.Thread.State.TIMED_WAITING;
import static java.lang.Thread.State.WAITING;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class SimulationThreads implements Executor {
  private static final long MAX_NANOS = (Long.MAX_VALUE >>> 1) - 1;
  public static final List<Thread> BLOCKED_THREADS = threadListInstance();
  public static final List<Runnable> WORK_QUEUE = workQueueInstance();
  public static final Executor EXECUTOR = new SimulationThreads();
  public static final PriorityQueue<RunnableScheduledFuture<Void>> DELAYED_QUEUE = delayedQueueInstance();


  private static List<Thread> threadListInstance() {
    // There are multiple versions of this class loaded, but we only want one instance of TIME
    // If this is being called by the boot classloader
    if (SimulationThreads.class.getClassLoader() == null) {
      return new LinkedList<>();
    }
    // otherwise, this is the system classloader instance, so try to get TIME from the boot instance
    // classloader one.
    try {
      Class<?> bootClazz = Class.forName(SimulationThreads.class.getCanonicalName(), true, null);
      return (List<Thread>) bootClazz.getField("BLOCKED_THREADS").get(null);
    } catch (ClassNotFoundException | IllegalAccessException | NoSuchFieldException e) {
      //      e.printStackTrace();
    }
    return new LinkedList<>();
  }

  private static List<Runnable> workQueueInstance() {
    // There are multiple versions of this class loaded, but we only want one instance of TIME
    // If this is being called by the boot classloader
    if (SimulationThreads.class.getClassLoader() == null) {
      return new ArrayList<>();
    }
    // otherwise, this is the system classloader instance, so try to get TIME from the boot instance
    // classloader one.
    try {
      Class<?> bootClazz = Class.forName(SimulationThreads.class.getCanonicalName(), true, null);
      return (List<Runnable>) bootClazz.getField("WORK_QUEUE").get(null);
    } catch (ClassNotFoundException | IllegalAccessException | NoSuchFieldException e) {
      //      e.printStackTrace();
    }
    return new ArrayList<>();
  }

  private static PriorityQueue<RunnableScheduledFuture<Void>>  delayedQueueInstance() {
    // There are multiple versions of this class loaded, but we only want one instance of TIME
    // If this is being called by the boot classloader
    if (SimulationThreads.class.getClassLoader() == null) {
      return new PriorityQueue<>();
    }
    // otherwise, this is the system classloader instance, so try to get TIME from the boot instance
    // classloader one.
    try {
      Class<?> bootClazz = Class.forName(SimulationThreads.class.getCanonicalName(), true, null);
      return (PriorityQueue<RunnableScheduledFuture<Void>> ) bootClazz.getField("DELAYED_QUEUE").get(null);
    } catch (ClassNotFoundException | IllegalAccessException | NoSuchFieldException e) {
      //      e.printStackTrace();
    }
    return new PriorityQueue<>();
  }

  public static Executor executor() {
    return EXECUTOR;
  }

  public static void afterYieldHook(Object virtualThread) {
    Thread thread = (Thread) virtualThread;
    if (thread.getState().equals(WAITING)
            || thread.getState().equals(BLOCKED)
            || thread.getState().equals(TIMED_WAITING)) {
      BLOCKED_THREADS.add((Thread)virtualThread);
    }
  }

  public static void reset() {
    BLOCKED_THREADS.forEach(Thread::interrupt);
    BLOCKED_THREADS.clear();
    DELAYED_QUEUE.forEach((future)->future.cancel(true));
    DELAYED_QUEUE.clear();
    WORK_QUEUE.clear();
  }

  @Override
  public void execute(Runnable command) {
    if (command!=null) {
      WORK_QUEUE.add(command);
    }
  }



  public static Future<?> schedule(Runnable command, long delay, TimeUnit unit) {
    DelayedTask task =
            new DelayedTask(command, triggerTime(delay, unit));
    if (task.getDelay(NANOSECONDS) == 0) {
      EXECUTOR.execute(task);
    } else {
      DELAYED_QUEUE.add(task);
    }
    return task;
  }

  /**
   * Returns the nanoTime-based trigger time of a delayed action.
   */
  private static long triggerTime(long delay, TimeUnit unit) {
    return triggerTime(unit.toNanos((delay < 0) ? 0 : delay));
  }

  /**
   * Returns the nanoTime-based trigger time of a delayed action.
   */
  private static long triggerTime(long delay) {
    return SimulationTime.onNanoTime() + Math.min(delay, MAX_NANOS);
  }

  public static int blockedThreadCount()
  {
    return BLOCKED_THREADS.size();
  }

  public static int workingThreadCount()
  {
    return WORK_QUEUE.size();
  }

  public static int delayedThreadCount()
  {
    return DELAYED_QUEUE.size();
  }

  public static int threadCount()
  {
    return delayedThreadCount()+workingThreadCount()+blockedThreadCount();
  }
}
