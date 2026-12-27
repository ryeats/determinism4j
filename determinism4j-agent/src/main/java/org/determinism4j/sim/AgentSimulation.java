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
package org.determinism4j.sim;

import static java.lang.Thread.State.BLOCKED;
import static java.lang.Thread.State.TIMED_WAITING;
import static java.lang.Thread.State.WAITING;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketImplFactory;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;
import org.determinism4j.bootstrap.SimulationRandom;
import org.determinism4j.bootstrap.SimulationThreads;
import org.determinism4j.bootstrap.SimulationTime;
import org.determinism4j.net.InVmNetworkRegistry;
import org.determinism4j.net.InVmSocketImpl;
import org.determinism4j.net.NetworkChaosHandler;
import org.determinism4j.sim.chaos.ChaosBuilder;
import org.determinism4j.sim.chaos.ChaosScheduler;

public class AgentSimulation {
  private static final Class<?> VIRTUAL_THREAD_CLASS;
  private static final Method VIRTUAL_THREAD_UNBLOCK;
  private static final Method COMPARE_AND_SET_ON_WAITING_LIST;
  private static final Field ON_WAITING_LIST;
  private static final ExecutorService EXECUTOR_SERVICE =
      Executors.newVirtualThreadPerTaskExecutor();

  private static StringBuffer stepWorkLog = new StringBuffer();
  private static String previousWorkLog;
  private static int nonDeterminismDetected = -1;
  private static final ScheduledExecutorService scheduler =
      Executors.newScheduledThreadPool(0, Thread.ofVirtual().factory());
  private static Duration duration;
  private static final List<Future<?>> testTasks = new ArrayList<>();
  private static Supplier<Boolean> completionChecker = null;
  private static long endTime = -1;
  private static ChaosScheduler chaosScheduler;
  private static SimulationMetrics metrics = new SimulationMetrics();
  private static int lastPicked = 0;

  static {
    try {
      VIRTUAL_THREAD_CLASS = Class.forName("java.lang.VirtualThread");
      Method virtualThreadUnblock = VIRTUAL_THREAD_CLASS.getDeclaredMethod("unblock");
      virtualThreadUnblock.setAccessible(true);
      VIRTUAL_THREAD_UNBLOCK = virtualThreadUnblock;

      Method compareAndSetOnWaitingList =
          VIRTUAL_THREAD_CLASS.getDeclaredMethod(
              "compareAndSetOnWaitingList", boolean.class, boolean.class);
      compareAndSetOnWaitingList.setAccessible(true);
      COMPARE_AND_SET_ON_WAITING_LIST = compareAndSetOnWaitingList;

      Field onWaitingList = VIRTUAL_THREAD_CLASS.getDeclaredField("onWaitingList");
      onWaitingList.setAccessible(true);
      ON_WAITING_LIST = onWaitingList;
      // TODO this api eventually will go away will need to figure out a new way to do this
      Socket.setSocketImplFactory((SocketImplFactory) InVmSocketImpl::new);
      ServerSocket.setSocketFactory((SocketImplFactory) InVmSocketImpl::new);
      // TODO currently don't have a way to stub out all file system calls with the agent
    } catch (Exception e) {
      throw new InternalError(e);
    }
  }

  public static void unblock(Object vThread) {
    try {
      VIRTUAL_THREAD_UNBLOCK.invoke(vThread);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public static boolean isOnWaitingList(Object vThread) {
    try {
      return ON_WAITING_LIST.getBoolean(vThread);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  public static boolean compareAndSetOnWaitingList(Object thread, boolean compare, boolean set) {
    try {
      return (boolean) COMPARE_AND_SET_ON_WAITING_LIST.invoke(thread, compare, set);
    } catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  private AgentSimulation() {}

  public static void main() {
    System.err.println("Simulation started.");
    try {
      String duration = System.getProperty("simulationTimeDuration");
      if (duration != null && !duration.isBlank()) {

        start(Duration.parse(duration), System.getProperty("workLog"));
      }
      start(System.getProperty("workLog"));
    } catch (Exception e) {
      e.printStackTrace();
    }
    System.err.println("Simulation finished.");
  }

  public static void start(Duration simulationTimeDuration, String previousWorkLog) {

    AgentSimulation.duration = simulationTimeDuration;
    endTime = SimulationTime.TIME.get() + duration.toMillis();
    start(previousWorkLog);
  }

  public static void start(String previousWorkLog) {
    //    AgentSimulation.reset();
    AgentSimulation.previousWorkLog = previousWorkLog;
    SimulationThreads.WORK_QUEUE.add(AgentSimulation::tick);
    metrics = new SimulationMetrics(Path.of("target", SimulationRandom.SEED + ".csv"));
    metrics.registerMetrics("time", SimulationTime.TIME::get);
    metrics.registerMetrics("pick", () -> AgentSimulation.lastPicked);
    metrics.registerMetrics("work", SimulationThreads.WORK_QUEUE::size);
    metrics.registerMetrics("delayed", SimulationThreads.DELAYED_QUEUE::size);
    metrics.registerMetrics("blocked", SimulationThreads.BLOCKED_THREADS::size);
    loop();
  }

  public static void reset() {
    SimulationThreads.reset();
    SimulationTime.reset();
    SimulationRandom.reset();
    stepWorkLog = new StringBuffer();
    nonDeterminismDetected = -1;
  }

  private static void tick() {
    SimulationTime.TIME.addAndGet(1000);
    if (endTime < 0 || SimulationTime.TIME.get() < endTime) {
      SimulationThreads.WORK_QUEUE.add(AgentSimulation::tick);
    }
  }

  private static boolean isDone() {
    if (endTime >= 0 && SimulationTime.TIME.get() >= endTime) {
      return true;
    }
    if (completionChecker != null) {
      return completionChecker.get();
    }
    return !testTasks.isEmpty() && testTasks.stream().noneMatch(Predicate.not(Future::isDone));
  }

  private static void loop() {
    Optional<Runnable> task = getNext();
    while ((task.isPresent() || !SimulationThreads.DELAYED_QUEUE.isEmpty()) && !isDone()) {
      metrics.record();
      task.ifPresent(Runnable::run);
      task = getNext();
    }
  }

  public static void checkThreadsToUnblock() {
    Iterator<Thread> iter = SimulationThreads.BLOCKED_THREADS.iterator();
    while (iter.hasNext()) {
      Thread thread = iter.next();
      // TODO virtual thread state of BLOCKING or BLOCKED is equivalent to Thread.getState()?
      if (thread.getState().equals(WAITING)
          || thread.getState().equals(BLOCKED)
          || thread.getState().equals(TIMED_WAITING)) {
        if (isOnWaitingList(thread) && compareAndSetOnWaitingList(thread, true, false)) {
          unblock(thread);
        }
      } else {
        iter.remove();
      }
    }
  }

  public static void checkDelayQueue() {
    // TODO probably should do peek instead
    SimulationThreads.DELAYED_QUEUE.removeIf(
        scheduledFuture -> {
          boolean remove = scheduledFuture.getDelay(TimeUnit.MILLISECONDS) <= 0;
          if (remove) {
            EXECUTOR_SERVICE.submit(scheduledFuture);
          }
          return remove;
        });
  }

  public static Optional<Runnable> getNext() {
    checkThreadsToUnblock();
    checkDelayQueue();
    synchronized (SimulationThreads.WORK_QUEUE) {
      if (SimulationThreads.WORK_QUEUE.isEmpty()) {
        return Optional.empty();
      }

      int size = SimulationThreads.WORK_QUEUE.size();
      stepWorkLog.append(size);
      int pick = lastPicked = SimulationRandom.RANDOM.nextInt(size);
      if (previousWorkLog != null) {
        if (nonDeterminismDetected < 0 && !previousWorkLog.startsWith(stepWorkLog.toString())) {
          nonDeterminismDetected = stepWorkLog.length();
        }
      }
      Runnable task = SimulationThreads.WORK_QUEUE.remove(pick);
      return Optional.ofNullable(task);
    }
  }

  public static void scheduleTestTask(Runnable runnable) {
    testTasks.add(EXECUTOR_SERVICE.submit(runnable));
  }

  public static void scheduleTestTask(Runnable runnable, Duration delay) {
    testTasks.add(scheduler.schedule(runnable, delay.toMillis(), TimeUnit.MILLISECONDS));
  }

  public static List<Future<?>> getTestTasks() {
    return testTasks;
  }

  public static void setCompletionChecker(Supplier<Boolean> completionChecker) {
    AgentSimulation.completionChecker = completionChecker;
  }

  public static Duration getDuration() {
    return duration;
  }

  public static ScheduledExecutorService getScheduler() {
    return scheduler;
  }

  public static long getSeed() {
    return SimulationRandom.getSimulationSeed();
  }

  public static int stepNonDeterminismWasDetected() {
    return nonDeterminismDetected;
  }

  public static String getStepWorkLog() {
    return stepWorkLog.toString();
  }

  public static void configureChaosScheduler(double intensity, Supplier<Boolean> recoveryChecker) {
    if (chaosScheduler == null) {
      chaosScheduler =
          new ChaosScheduler(scheduler, SimulationRandom.getRandom(), intensity, recoveryChecker);
      InVmNetworkRegistry.setBindHandler(new NetworkChaosHandler(chaosScheduler::chaosBuilder));
    } else {
      chaosScheduler.setIntensity(intensity);
      chaosScheduler.setRecoveryChecker(recoveryChecker);
    }
  }

  public static void configureChaosScheduler(double intensity) {
    if (chaosScheduler == null) {
      chaosScheduler = new ChaosScheduler(scheduler, SimulationRandom.getRandom(), intensity, null);
      InVmNetworkRegistry.setBindHandler(new NetworkChaosHandler(chaosScheduler::chaosBuilder));
      metrics.registerMetrics("chaos", chaosScheduler::active);
    } else {
      chaosScheduler.setIntensity(intensity);
    }
  }

  public static ChaosBuilder chaosBuilder() {
    if (chaosScheduler == null) {
      throw new IllegalStateException("Chaos scheduler not configured.");
    }
    return chaosScheduler.chaosBuilder();
  }

  public static void registerChaosTask(Runnable toggleable) {
    if (chaosScheduler == null) {
      throw new IllegalStateException("Chaos scheduler not configured.");
    }
    chaosScheduler.registerChaosTask(toggleable);
  }

  public static void registerMetric(String name, Supplier<?> metricSupplier) {
    metrics.registerMetrics(name, metricSupplier);
  }
}
