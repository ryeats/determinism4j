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
package org.determinism4j.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.locks.ReentrantLock;
import org.determinism4j.sim.AgentSimulation;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;

class SimulationThreadsTest {

  @Test
  void threadYieldExecutorService() {
    // This is the simplest form of the test but hides what is going on
    ThreadFactory tf = Thread.ofVirtual().factory();
    ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);
    Future<?> taskFuture = executorService.submit(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(taskFuture).isNotDone();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture).isDone();
  }

  @Test
  void threadYield() {
    Thread thread = Thread.ofVirtual().start(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    assertThat(task).isPresent();
    task.get().run(); // Before yielding run task to yield
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run(); // After yielding run
    assertThat(thread.getState()).isEqualTo(Thread.State.TERMINATED);
  }

  @Test
  void threadSleep() {
    ThreadFactory tf = Thread.ofVirtual().factory();
    Thread thread =
        tf.newThread(
            () -> {
              try {
                Thread.sleep(2000);
              } catch (InterruptedException e) {
                throw new RuntimeException(e);
              }
            });
    assertThat(thread.getState()).isEqualTo(Thread.State.NEW);
    thread.start();
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    assertThat(task).isPresent();
    task.get().run(); // Before sleeping run
    assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    task = AgentSimulation.getNext();
    assertThat(task).isNotPresent();
    SimulationTime.advanceClock(Duration.of(1, ChronoUnit.SECONDS));
    assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    task = AgentSimulation.getNext();
    assertThat(task).isNotPresent();
    SimulationTime.advanceClock(Duration.of(2, ChronoUnit.SECONDS));
    task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.TIMED_WAITING);
    assertThat(task).isPresent();
    // the slept thread is wrapped in a delayedTask runnable we need to run that to wake up the
    // original thread
    task.get().run();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    task = AgentSimulation.getNext();
    task.get().run(); // After sleeping run to termination
    assertThat(thread.getState()).isEqualTo(Thread.State.TERMINATED);
  }

  @Test
  void reentrantLock() {
    Lock LOCK = new ReentrantLock();
    LOCK.lock();
    ThreadFactory tf = Thread.ofVirtual().factory();
    Thread thread = tf.newThread(LOCK::lock);
    thread.start();
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    assertThat(task).isPresent();
    task.get().run();
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
    LOCK.unlock();
    task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    assertThat(task).isPresent();
    task.get().run();
    assertThat(thread.getState()).isEqualTo(Thread.State.TERMINATED);
  }

  @Test
  void lockSupportPark() {
    ThreadFactory tf = Thread.ofVirtual().factory();
    Thread thread = tf.newThread(LockSupport::park);
    assertThat(thread.getState()).isEqualTo(Thread.State.NEW);
    thread.start();
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(thread.getState()).isEqualTo(Thread.State.RUNNABLE);
    assertThat(task).isPresent();
    task.get().run(); // Before yielding run task to park
    assertThat(thread.getState()).isEqualTo(Thread.State.WAITING);
    LockSupport.unpark(thread);
    task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run(); // After park run
    assertThat(thread.getState()).isEqualTo(Thread.State.TERMINATED);
  }

  @Test
  void synchronizedMethod() {
    ThreadFactory tf = Thread.ofVirtual().factory();
    ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);
    Future<?> taskFuture =
        executorService.submit(
            () -> {
              synchronizeMethod(5000);
            });
    assertThat(taskFuture).isNotDone();
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run();
    Future<?> secondTaskFuture =
        executorService.submit(
            () -> {
              synchronizeMethod(2000);
            });
    assertThat(secondTaskFuture).isNotDone();
    task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run();
    SimulationTime.advanceClock(Duration.of(3, ChronoUnit.SECONDS));
    task = AgentSimulation.getNext();
    assertThat(task).isNotPresent();
    assertThat(taskFuture).isNotDone();
    assertThat(secondTaskFuture).isNotDone();
    SimulationTime.advanceClock(Duration.of(3, ChronoUnit.SECONDS));
    task = AgentSimulation.getNext();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture).isDone();
    assertThat(secondTaskFuture).isNotDone();
    SimulationTime.advanceClock(Duration.of(3, ChronoUnit.SECONDS));
    task = AgentSimulation.getNext();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(secondTaskFuture).isDone();
  }

  public synchronized void synchronizeMethod(int sleep) {
    try {
      Thread.sleep(sleep);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  @Test
  void objectWait() throws InterruptedException {
    Object lock = new Object();
    ThreadFactory tf = Thread.ofVirtual().factory();
    ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);
    Future<?> taskFuture =
        executorService.submit(
            () -> {
              objectWait(lock);
            });
    assertThat(taskFuture).isNotDone();
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run();
    Future<?> secondTaskFuture =
        executorService.submit(
            () -> {
              objectWait(lock);
            });
    task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run();
    assertThat(secondTaskFuture).isNotDone();
    SimulationTime.advanceClock(Duration.of(3, ChronoUnit.SECONDS));
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture).isDone();
    assertThat(secondTaskFuture).isDone();
  }

  public void objectWait(Object lock) {
    synchronized (lock) {
      try {
        lock.wait(2000);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  void waitNotifyAll() {
    int initialBlockedThreadsCount = SimulationThreads.blockedThreadCount();
    Object lock = new Object();
    ThreadFactory tf = Thread.ofVirtual().factory();
    ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);
    Future<?> taskFuture1 =
        executorService.submit(
            () -> {
              waitNotifyAll(lock, executorService);
            });
    Future<?> taskFuture2 =
        executorService.submit(
            () -> {
              waitNotifyAll(lock, executorService);
            });
    Future<?> taskFuture3 =
        executorService.submit(
            () -> {
              waitNotifyAll(lock, executorService);
            });
    Future<?> taskFuture4 =
        executorService.submit(
            () -> {
              waitNotifyAll(lock, executorService);
            });
    Optional<Runnable> task = AgentSimulation.getNext();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
      //      System.out.println("work:"+SimulationThreads.workingThreadCount());
      //      System.out.println("blocked:"+SimulationThreads.blockedThreadCount());
      //      System.out.println("Task1:"+taskFuture1.isDone()+" task2:"+taskFuture2.isDone()+"
      // task3:"+taskFuture3.isDone()+" task4:"+taskFuture3.isDone());
    }

    assertThat(SimulationThreads.workingThreadCount()).isEqualTo(0);
    assertThat(SimulationThreads.blockedThreadCount()).isEqualTo(initialBlockedThreadsCount);
    assertThat(taskFuture1).isDone();
    assertThat(taskFuture2).isDone();
    assertThat(taskFuture3).isDone();
    assertThat(taskFuture4).isDone();
  }

  public static void waitNotifyAll(Object lock, ExecutorService es) {
    es.submit(
        () -> {
          synchronized (lock) {
            lock.notifyAll(); // Wakes up one waiting thread
          }
        });
    synchronized (lock) {
      try {
        lock.wait(5);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  void waitNotifyOne() {
    // TODO some test is not unblocking all threads
    int initialBlockedThreadsCount = SimulationThreads.blockedThreadCount();
    //    System.out.println("Starting blocked:"+SimulationThreads.blockedThreadCount());
    Object lock = new Object();
    ThreadFactory tf = Thread.ofVirtual().factory();
    ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);
    Future<?> taskFuture1 =
        executorService.submit(
            () -> {
              waitNotify(lock, executorService);
            });
    Future<?> taskFuture2 =
        executorService.submit(
            () -> {
              waitNotify(lock, executorService);
            });
    Future<?> taskFuture3 =
        executorService.submit(
            () -> {
              waitNotify(lock, executorService);
            });
    Future<?> taskFuture4 =
        executorService.submit(
            () -> {
              waitNotify(lock, executorService);
            });
    Optional<Runnable> task = AgentSimulation.getNext();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
      //      System.out.println("work:"+SimulationThreads.workingThreadCount());
      //      System.out.println("blocked:"+SimulationThreads.blockedThreadCount());
      //      System.out.println("Task1:"+taskFuture1.isDone()+" task2:"+taskFuture2.isDone()+"
      // task3:"+taskFuture3.isDone()+" task4:"+taskFuture4.isDone());
    }

    assertThat(SimulationThreads.workingThreadCount()).isEqualTo(0);
    assertThat(SimulationThreads.blockedThreadCount()).isEqualTo(initialBlockedThreadsCount);
    assertThat(taskFuture1).isDone();
    assertThat(taskFuture2).isDone();
    assertThat(taskFuture3).isDone();
    assertThat(taskFuture4).isDone();
  }

  public static void waitNotify(Object lock, ExecutorService es) {
    es.submit(
        () -> {
          synchronized (lock) {
            lock.notifyAll(); // Wakes up one waiting thread
          }
        });
    synchronized (lock) {
      try {
        lock.wait(5);
      } catch (InterruptedException e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Test
  void spawnThreads() {
    ThreadFactory tf = Executors.defaultThreadFactory();
    ExecutorService es = Executors.newFixedThreadPool(1, tf);
    Future<?> taskFuture = es.submit(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(taskFuture).isNotDone();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture).isDone();
  }

  @Test
  void completableFutureDefaultExecutor() {
    Executor executor = new CompletableFuture<Void>().defaultExecutor();
    executor.execute(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
  }

  @Test
  void completableFutureThenRunAsync() {
    CompletableFuture<Void> initialFuture = new CompletableFuture<Void>().newIncompleteFuture();
    CompletableFuture<Void> followOnFuture = initialFuture.thenRunAsync(Thread::yield);
    initialFuture.complete(null);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(followOnFuture).isNotDone();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(followOnFuture).isDone();
  }

  @Disabled
  @Test
  void completableFutureOrTimeout() {
    CompletableFuture<Void> initialFuture = new CompletableFuture<Void>().newIncompleteFuture();
    CompletableFuture<Void> followOnFuture = initialFuture.orTimeout(1000, TimeUnit.MILLISECONDS);
    //    initialFuture.complete(null);
    //    Optional<Runnable> task = AgentSimulation.getNext();
    //    assertThat(followOnFuture).isNotDone();
    //    assertThat(task).isPresent();
    //    while (task.isPresent()) {
    //      task.get().run();
    //      task = AgentSimulation.getNext();
    //    }
    //    assertThat(followOnFuture).isDone();
  }

  @Disabled
  @Test
  void completableFutureDelayedExecutor() {
    Executor executor = CompletableFuture.delayedExecutor(1000, TimeUnit.MILLISECONDS);
    executor.execute(Thread::yield);
    //    CompletableFuture<Void> followOnFuture =
    // initialFuture.thenRunAsync(()->{Thread.yield();});
    //    initialFuture.complete(null);
    //    Optional<Runnable> task = AgentSimulation.getNext();
    //    assertThat(followOnFuture).isNotDone();
    //    assertThat(task).isPresent();
    //    while (task.isPresent()) {
    //      task.get().run();
    //      task = AgentSimulation.getNext();
    //    }
    //    assertThat(followOnFuture).isDone();
  }

  @Test
  void completableFutureRunAsync() {
    CompletableFuture<Void> taskFuture = CompletableFuture.runAsync(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(taskFuture).isNotDone();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture).isDone();
  }

  @Test
  void completableFutureSupplyAsync() {
    CompletableFuture<Void> taskFuture =
        CompletableFuture.supplyAsync(
                () -> {
                  return "Done";
                })
            .thenAcceptAsync(
                (s) -> {
                  return;
                });
    Optional<Runnable> task = AgentSimulation.getNext();
    task.get().run();
    assertThat(taskFuture).isNotDone();
    task = AgentSimulation.getNext();
    assertThat(task).isPresent();
    task.get().run();
    assertThat(taskFuture).isDone();
  }

  @Test
  void spawnThreadsFromPool() {
    ThreadFactory tf = Executors.defaultThreadFactory();
    ExecutorService es = Executors.newFixedThreadPool(3, tf);
    Future<?> taskFuture1 = es.submit(Thread::yield);
    Future<?> taskFuture2 = es.submit(Thread::yield);
    Future<?> taskFuture3 = es.submit(Thread::yield);

    Future<?> taskFuture4 = es.submit(Thread::yield);
    Future<?> taskFuture5 = es.submit(Thread::yield);
    Future<?> taskFuture6 = es.submit(Thread::yield);
    Optional<Runnable> task = AgentSimulation.getNext();
    assertThat(taskFuture1).isNotDone();
    assertThat(task).isPresent();
    while (task.isPresent()) {
      // pool will block the remaining 3 tasks until one of the first 3 complete
      assertThat(SimulationThreads.workingThreadCount()).isLessThanOrEqualTo(3);
      task.get().run();
      task = AgentSimulation.getNext();
    }
    assertThat(taskFuture1).isDone();
    assertThat(taskFuture2).isDone();
    assertThat(taskFuture3).isDone();
    assertThat(taskFuture4).isDone();
    assertThat(taskFuture5).isDone();
    assertThat(taskFuture6).isDone();
  }

  @Test
  void scheduledExecutorService() {
    Instant startTime = Instant.now();
    Instant endTime = Instant.now().plus(Duration.ofSeconds(10));
    ThreadFactory tf = Thread.ofVirtual().factory();
    ScheduledExecutorService es = Executors.newSingleThreadScheduledExecutor(tf);
    Future<Duration> taskFuture1 =
        es.schedule(() -> Duration.between(startTime, Instant.now()), 1, TimeUnit.SECONDS);
    Future<Duration> taskFuture2 =
        es.schedule(() -> Duration.between(startTime, Instant.now()), 5, TimeUnit.SECONDS);
    Future<Duration> taskFuture3 =
        es.schedule(() -> Duration.between(startTime, Instant.now()), 7, TimeUnit.SECONDS);
    while (Instant.now().isBefore(endTime)) {
      SimulationTime.advanceClock(Duration.of(2, ChronoUnit.SECONDS));
      Optional<Runnable> task = AgentSimulation.getNext();
      while (task.isPresent()) {
        task.get().run();
        task = AgentSimulation.getNext();
      }
    }
    assertThat(taskFuture1).isDone();
    assertThat(taskFuture2).isDone();
    assertThat(taskFuture3).isDone();
    assertThat(taskFuture1.resultNow()).isGreaterThan(Duration.of(1, ChronoUnit.SECONDS));
    assertThat(taskFuture2.resultNow()).isGreaterThan(Duration.of(5, ChronoUnit.SECONDS));
    assertThat(taskFuture3.resultNow()).isGreaterThan(Duration.of(7, ChronoUnit.SECONDS));
  }

  @Test
  void checkNonDeterministicVirtualThreadUnblockerNotStarted() throws InterruptedException {
    // Make sure Virtual Thread class is loaded and would start the thread unblocker thread.
    Thread.ofVirtual().factory().newThread(() -> {});
    assertThat(checkForThreadByName("VirtualThread-unblocker")).isFalse();
  }

  public static boolean checkForThreadByName(String threadName) throws InterruptedException {
    if (threadName == null) return false;

    // Retrieve all active threads in the JVM
    Set<Thread> threadSet = Thread.getAllStackTraces().keySet();

    for (Thread thread : threadSet) {
      if (thread.getName().contains(threadName)) {
        return true;
      }
    }
    return false;
  }
}
