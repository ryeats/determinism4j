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

import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.DELETE_ON_CLOSE;
import static java.nio.file.StandardOpenOption.WRITE;
import static org.assertj.core.api.Assertions.assertThat;

import com.google.common.jimfs.Configuration;
import com.google.common.jimfs.Jimfs;
import java.io.BufferedReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.channels.AsynchronousFileChannel;
import java.nio.channels.CompletionHandler;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystem;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.SecureRandom;
import java.time.Duration;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;
import org.determinism4j.net.EchoClient;
import org.determinism4j.net.EchoServer;
import org.determinism4j.net.InVmNetworkRegistry;
import org.determinism4j.net.NetworkProfile;
import org.junit.jupiter.api.Test;

class AgentSimulationTest {
  private static StringBuffer LOG = new StringBuffer();
  static FileSystem FS;
  private static Lock LOCK = new ReentrantLock();

  @Test
  void scheduledExecutorServiceShutdown() {
    //    ThreadFactory tf = Executors.defaultThreadFactory();
    //    //    ThreadFactory tf = Thread.ofVirtual().factory();
    //    try (ScheduledExecutorService es = Executors.newSingleThreadScheduledExecutor(tf)) {
    //      es.schedule(
    //              () -> {
    //                LOG.append(id);
    //              },
    //              1,
    //              TimeUnit.SECONDS);
    //      es.shutdown();
    //      es.awaitTermination(1000, TimeUnit.SECONDS);
    //    }
  }

  @Test
  void simpleSimulationStart() {}

  @Test
  void start() throws IOException {
    String execFingerPrint = null;
    InVmNetworkRegistry.setDefaultNetworkProfile(new NetworkProfile(2000, 1000, 0.1, 1400));
    for (int i = 0; i < 100; i++) {
      AgentSimulation.reset();
      LOCK = new ReentrantLock();
      //      FS = FileSystems.getDefault();
      FS = Jimfs.newFileSystem(Configuration.unix());
      //      FS = MemoryFileSystemBuilder.newEmpty().build(); //seed = 6021896525204316492
      Path filePath = FS.getPath("./target/test.txt");
      Files.createDirectories(filePath.getParent());
      Files.write(
          filePath, "This is a test".getBytes(StandardCharsets.UTF_8), StandardOpenOption.CREATE);
      ThreadFactory tf = Thread.ofVirtual().factory();
      ExecutorService executorService = Executors.newThreadPerTaskExecutor(tf);

      Future<?> a = executorService.submit(() -> contentiousTestMethod("a"));
      Future<?> b = executorService.submit(() -> contentiousTestMethod("b"));
      Future<?> c = executorService.submit(() -> contentiousTestMethod("c"));
      Future<?> d = executorService.submit(() -> contentiousTestMethod("d"));
      Future<?> e = executorService.submit(() -> contentiousTestMethod("e"));

      // These actually complete before all the cleanup is finished its possible to finish earlier
      // just not sure if I could miss issues doing so.
      //      AgentSimulation.setStateChecker(
      //          () -> a.isDone() && b.isDone() && c.isDone() && d.isDone() && e.isDone());
      AgentSimulation.start(Duration.ofSeconds(150), execFingerPrint);
      if (AgentSimulation.stepNonDeterminismWasDetected() >= 0) {
        // Non-deterministic
        System.out.print("ND" + AgentSimulation.stepNonDeterminismWasDetected() + "\t");
      } else {
        execFingerPrint = AgentSimulation.getStepWorkLog();
      }
      System.out.print(LOG);
      System.out.println("\t" + AgentSimulation.getStepWorkLog());
      LOG = new StringBuffer();
      LOCK = new ReentrantLock();
      assertThat(AgentSimulation.stepNonDeterminismWasDetected()).isEqualTo(-1);
      assertThat(a).isDone();
      assertThat(b).isDone();
      assertThat(c).isDone();
      assertThat(d).isDone();
      assertThat(e).isDone();
    }
  }

  public static <T> CompletableFuture<T> toCompletableFuture(Future<T> future) {
    return CompletableFuture.supplyAsync(
        () -> {
          try {
            // This blocks the background thread until the Future completes
            return future.get();
          } catch (InterruptedException | ExecutionException e) {
            throw new CompletionException(e);
          }
        });
  }

  public static void contentiousTestMethod(String id) {
    try {
      int i = 0;
      LOG.append(id);

      threadYield(i++);
      LOG.append(id);

      // I didn't think this would interleave, but it does seem to
      // since we don't always see b3b d3d
      synchronizedMethod(i++);
      LOG.append(id);

      lock(i++);
      LOG.append(id);

      sleepThread(i++);
      LOG.append(id);

      wait(i++);
      LOG.append(id);

      // Object wait and object.notifyAll are awoken by a system thread so this is not deterministic
      waitNotifyAll(i++);
      LOG.append(id);

      waitNotifyOne(i++);
      LOG.append(id);

      //      // Implicitly calling Object.wait and Object.notifyAll
      synchronizedYield(i++);
      LOG.append(id);

      randomYield(i++);
      LOG.append(id);

      // TODO implement SecureRandomSpi
      //      secureRandomYield(i++);
      //      LOG.append(id);

      // TODO this is finky/broken not releasing resource?
      //      spawnScheduledThread(i++);
      //      LOG.append(id);

      spawnThread(i++);
      LOG.append(id);

      spawnVirtualThread(i++);
      LOG.append(id);

      syncLocalNetworkIO(i++);
      LOG.append(id);

      asyncFileWrite(i++);
      LOG.append(id);

      asyncFileRead(i++);
      LOG.append(id);

      // TODO class loading issue need to fix with something like what byte buddy uses
      //      nettyAsyncLocalNetworkIO(i++);
      //      LOG.append(id);

      // Below are a bunch of tests that will obviously introduce some level of indeterminism in
      // order to confirm that it can be detected

      //      synchronousFileIO(i++);
      //      LOG.append(id);

      //      synchronousNetworkIO(i++);
      //      LOG.append(id);

      //      syncLocalNetworkIO(i++);
      //      LOG.append(id);

      // InputStream.read():
      // OutputStream.write():
      // BlockingQueue.take(): Waits for an element to become available in the queue.
      // BlockingQueue.put(): Waits for space to become available in the queue.
      // CountDownLatch.await(): Waits until the counter reaches zero.
      // CyclicBarrier.await(): Waits for all parties to arrive at the barrier.
      // Future.get()
      // Thread.join()
      // java file and network nio
    } catch (Exception e) {
      System.out.println("Error: " + e.getMessage());
      throw new RuntimeException(e);
    }
  }

  public static void sleepThread(int id) throws InterruptedException {
    Thread.sleep(3);
    LOG.append(id);
  }

  public static void threadYield(int id) {
    Thread.yield();
    LOG.append(id);
  }

  // Most random won't have an observable impact on execution order unless it triggers a failure so
  // we will simulate an impact by yielding a random number of times
  public static void randomYield(int id) {
    Random rand = new Random();
    while (rand.nextBoolean()) {
      Thread.yield();
    }
    LOG.append(id);
  }

  public static void secureRandomYield(int id) {
    SecureRandom sRand = new SecureRandom();
    while (sRand.nextBoolean()) {
      Thread.yield();
    }
    LOG.append(id);
  }

  public static synchronized void synchronizedYield(int id) {
    Thread.yield();
    LOG.append(id);
  }

  public static synchronized void spawnVirtualThread(int id) throws InterruptedException {
    ThreadFactory tf = Thread.ofVirtual().factory();
    //    ThreadFactory tf = Executors.defaultThreadFactory();
    try (ExecutorService es = Executors.newFixedThreadPool(1, tf)) {
      es.submit(
          () -> {
            LOG.append(id);
          });
      es.shutdown();
      es.awaitTermination(1000, TimeUnit.SECONDS);
    }
  }

  public static synchronized void spawnThread(int id) throws InterruptedException {
    ThreadFactory tf = Executors.defaultThreadFactory();
    try (ExecutorService es = Executors.newFixedThreadPool(1, tf)) {
      es.submit(
          () -> {
            LOG.append(id);
          });
      es.shutdown();
      es.awaitTermination(1000, TimeUnit.SECONDS);
    }
  }

  public static synchronized void spawnScheduledThread(int id) throws InterruptedException {
    ThreadFactory tf = Executors.defaultThreadFactory();
    //    ThreadFactory tf = Thread.ofVirtual().factory();
    try (ScheduledExecutorService es = Executors.newSingleThreadScheduledExecutor(tf)) {
      es.schedule(
          () -> {
            LOG.append(id);
          },
          1,
          TimeUnit.SECONDS);
      es.shutdown();
      es.awaitTermination(1000, TimeUnit.SECONDS);
    }
  }

  public static void wait(int id) throws InterruptedException {
    synchronized (LOG) {
      LOG.wait(2000);
      LOG.append(id);
    }
  }

  public static void waitNotifyAll(int id) throws InterruptedException {
    ExecutorService es = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory());
    es.submit(
        () -> {
          synchronized (LOG) {
            LOG.notifyAll(); // Wakes up one waiting thread
          }
        });
    synchronized (LOG) {
      LOG.wait(5);
      LOG.append(id);
    }
  }

  public static void waitNotifyOne(int id) throws InterruptedException {
    ExecutorService es = Executors.newThreadPerTaskExecutor(Thread.ofVirtual().factory());
    es.submit(
        () -> {
          synchronized (LOG) {
            LOG.notify(); // Wakes up one waiting thread
          }
        });
    synchronized (LOG) {
      LOG.wait(5);
      LOG.append(id);
    }
  }

  public static synchronized void synchronizedMethod(int id) {
    LOG.append(id);
  }

  public static void lock(int id) throws InterruptedException {
    LOCK.lock();
    Thread.yield();
    LOG.append(id);
    LOCK.unlock();
  }

  public static void synchronousFileIO(int id) {
    try (FileWriter writer = new FileWriter(Path.of("./target/" + id + ".txt").toFile())) {
      writer.write(LOG.toString());
      writer.flush();
      LOG.append(id);
    } catch (IOException e) {
      e.printStackTrace();
    }
  }

  public static void synchronousNetworkIO(int id) {
    String host = "www.google.com";
    int port = 80;

    try (Socket socket = new Socket(host, port);
        PrintWriter out = new PrintWriter(socket.getOutputStream(), true);
        BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream()))) {

      out.println("GET / HTTP/1.0");
      out.println("Host: " + host);
      out.println();

      String line;
      while ((line = in.readLine()) != null) {
        //                System.out.println(line.isEmpty());
        //                System.out.println(line);
      }

    } catch (IOException e) {
      e.printStackTrace();
    }
  }

  public static void syncLocalNetworkIO(int id) {
    int port = Math.abs(new Random().nextInt() % 65535);
    try (EchoServer server = new EchoServer(port)) {
      Thread.sleep(1000);
      EchoClient client = new EchoClient("localhost", port);
      String resp = client.send(LOG.toString());
      LOG.append(id);
    } catch (IOException | InterruptedException e) {
      throw new RuntimeException(e);
    }
  }

  //  public static void nettyAsyncLocalNetworkIO(int id)
  //          throws IOException, InterruptedException, ExecutionException {
  //    try (LocalEcho localEcho = new LocalEcho(new SecureRandom().nextInt() + "")) {
  //      CompletableFuture<String> future = new CompletableFuture<>();
  //      localEcho.server();
  //      localEcho.client(id + "", future::complete);
  //      LOG.append(future.get());
  //    }
  //  }

  public static void asyncFileRead(int id) {
    try {
      Path path = FS.getPath("./target/test.txt");
      AsynchronousFileChannel fileChannel =
          AsynchronousFileChannel.open(path, StandardOpenOption.READ);

      ByteBuffer buffer = ByteBuffer.allocate(1024);

      fileChannel.read(
          buffer,
          0,
          buffer,
          new CompletionHandler<Integer, ByteBuffer>() {

            @Override
            public void completed(Integer result, ByteBuffer attachment) {
              LOG.append(id);
            }

            @Override
            public void failed(Throwable exc, ByteBuffer attachment) {
              LOG.append(id);
              LOG.append("!");
            }
          });
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  public static void asyncFileWrite(int id) {
    try {
      Path path = FS.getPath("./target/  " + id + ".txt");
      AsynchronousFileChannel fileChannel =
          AsynchronousFileChannel.open(path, WRITE, CREATE, DELETE_ON_CLOSE);

      ByteBuffer buffer = ByteBuffer.allocate(2046);
      buffer.put(LOG.toString().getBytes());
      buffer.flip();

      fileChannel.write(
          buffer,
          0,
          buffer,
          new CompletionHandler<Integer, ByteBuffer>() {

            @Override
            public void completed(Integer result, ByteBuffer attachment) {
              LOG.append(id);
            }

            @Override
            public void failed(Throwable exc, ByteBuffer attachment) {
              LOG.append(id);
              LOG.append("!");
            }
          });
    } catch (IOException e) {
      throw new RuntimeException(e);
    }
  }
}
