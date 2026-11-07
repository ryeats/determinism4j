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
package org.determinism4j.gossip;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.Serializable;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.random.RandomGenerator;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

class GossipNodeTest {

  private NetworkAddress addrA;
  private InMemoryNetworkTransport transportA;
  private ScheduledExecutorService manualScheduler;
  private GossipNode nodeA;
  private TestClock mutableClock;

  @BeforeEach
  void setUp() {
    InMemoryNetworkTransport.clearNetwork();

    addrA = new NetworkAddress("127.0.0.1", 8001);
    transportA = new InMemoryNetworkTransport(addrA);
    manualScheduler = new ManualScheduledExecutor(); // Eliminates asynchronous task execution races
    mutableClock = new TestClock(Instant.now());

    nodeA = new GossipNode(addrA, transportA);
    nodeA.setScheduler(manualScheduler);
    nodeA.setClock(mutableClock);
  }

  @AfterEach
  void tearDown() throws Exception {
    nodeA.close();
    InMemoryNetworkTransport.clearNetwork();
  }

  @Nested
  class InitializationAndState {

    @Test
    void shouldInitializeSelfInClusterStateOnStart() throws IOException {
      nodeA.start(List.of(), 1000);

      Map<NetworkAddress, GossipEntry> state = nodeA.getClusterState();
      assertThat(state).containsKey(addrA);

      GossipEntry selfEntry = state.get(addrA);
      assertThat(selfEntry.version()).isEqualTo(1);
      assertThat(selfEntry.active()).isTrue();
      assertThat(selfEntry.payload()).isEqualTo("");
    }

    @Test
    void shouldIngestSeedAddressesOnStart() throws IOException {
      NetworkAddress seed = new NetworkAddress("127.0.0.1", 8002);
      nodeA.start(List.of(seed), 1000);

      Map<NetworkAddress, GossipEntry> state = nodeA.getClusterState();
      assertThat(state).containsKey(seed);
      assertThat(state.get(seed).version()).isZero();
    }

    @Test
    void shouldIncrementVersionWhenUpdatingLocalPayload() throws IOException {
      nodeA.start(List.of(), 1000);
      nodeA.updateLocalPayload("Update 1");

      GossipEntry entry = nodeA.getClusterState().get(addrA);
      assertThat(entry.version()).isEqualTo(2);
      assertThat(entry.payload()).isEqualTo("Update 1");
    }

    @Test
    void shouldCalculateVectorClockAsSumOfVersions() throws Exception {
      nodeA.start(List.of(), 1000);
      nodeA.updateLocalPayload("Data"); // version = 2

      NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
      try (InMemoryNetworkTransport transportB = new InMemoryNetworkTransport(addrB)) {
        GossipEntry[] incomingState = {
          new GossipEntry(addrB, 5, true, mutableClock.millis(), "Remote")
        };
        transportB.sendMessage(addrA, incomingState);
        Thread.sleep(50); // wait for virtual thread message delivery
      }

      assertThat(nodeA.vectorClock()).isEqualTo(7); // 2 + 5
    }
  }

  @Nested
  class StateMergingAndHeartbeats {

    private NetworkAddress addrB;

    @BeforeEach
    void startNode() throws IOException {
      nodeA.start(List.of(), 1000);
      addrB = new NetworkAddress("127.0.0.1", 8002);
    }

    @Test
    void shouldMergeHigherVersionOverLowerVersion() {
      GossipEntry[] stateUpdate = {
        new GossipEntry(addrB, 3, true, mutableClock.millis(), "New Data")
      };
      nodeA.routeIncomingMessage(
          addrA, stateUpdate); // Pass from addrA to avoid touching addrB's metadata

      GossipEntry current = nodeA.getClusterState().get(addrB);
      assertThat(current).isNotNull();
      assertThat(current.version()).isEqualTo(3);
      assertThat(current.payload()).isEqualTo("New Data");
    }

    @Test
    void shouldRejectLowerVersionIncomingState() {
      nodeA.routeIncomingMessage(
          addrA,
          new GossipEntry[] {new GossipEntry(addrB, 5, true, mutableClock.millis(), "Strong")});
      nodeA.routeIncomingMessage(
          addrA,
          new GossipEntry[] {new GossipEntry(addrB, 4, true, mutableClock.millis(), "Stale")});

      GossipEntry current = nodeA.getClusterState().get(addrB);
      assertThat(current.version()).isEqualTo(5);
      assertThat(current.payload()).isEqualTo("Strong");
    }

    @Test
    void shouldAcceptNewerTimestampWhenVersionsMatch() {
      long initialTime = mutableClock.millis();
      nodeA.routeIncomingMessage(
          addrA, new GossipEntry[] {new GossipEntry(addrB, 2, true, initialTime, "A")});

      long newerTime = initialTime + 500;
      nodeA.routeIncomingMessage(
          addrA,
          new GossipEntry[] {new GossipEntry(addrB, 2, true, newerTime, "B")}); // Pass from addrA

      GossipEntry current = nodeA.getClusterState().get(addrB);
      assertThat(current.lastUpdated()).isEqualTo(newerTime);
      assertThat(current.payload()).isEqualTo("B");
    }
  }

  @Nested
  class RoutingAndListeners {

    @Test
    void shouldThrowExceptionWhenApplicationPayloadIsGossipArray() throws IOException {
      nodeA.start(List.of(), 1000);
      NetworkAddress target = new NetworkAddress("127.0.0.1", 8002);
      GossipEntry[] illegalPayload = new GossipEntry[0];

      assertThatThrownBy(() -> nodeA.sendApplicationMessage(target, illegalPayload))
          .isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("Reserved routing entity");
    }

    @Test
    void shouldRouteCustomMessageToRegisteredListeners() throws Exception {
      nodeA.start(List.of(), 1000);

      CountDownLatch latch = new CountDownLatch(1);
      AtomicReference<String> receivedPayload = new AtomicReference<>();

      nodeA.registerPayloadListener(
          String.class,
          msg -> {
            receivedPayload.set(msg);
            latch.countDown();
          });

      NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
      try (InMemoryNetworkTransport transportB = new InMemoryNetworkTransport(addrB)) {
        transportB.sendMessage(addrA, "Hello Application Subsystem");

        boolean completed = latch.await(200, TimeUnit.MILLISECONDS);
        assertThat(completed).isTrue();
        assertThat(receivedPayload.get()).isEqualTo("Hello Application Subsystem");
      }
    }
  }

  @Nested
  class AntiEntropyAndFailureDetection {

    @Test
    void shouldTombstoneDeadPeersPastThreshold() throws IOException {
      nodeA.start(List.of(), 100);
      NetworkAddress deadPeer = new NetworkAddress("127.0.0.1", 8005);

      nodeA.routeIncomingMessage(
          deadPeer,
          new GossipEntry[] {new GossipEntry(deadPeer, 1, true, mutableClock.millis(), "Data")});

      mutableClock.forwardMillis(11_000); // Advance past 10s failure threshold
      nodeA.checkFailures(); // Trigger manually without asynchronous thread race quirks

      GossipEntry tombstonedEntry = nodeA.getClusterState().get(deadPeer);
      assertThat(tombstonedEntry).isNotNull();
      assertThat(tombstonedEntry.active()).isFalse();
      assertThat(tombstonedEntry.version()).isEqualTo(2);
    }

    @Test
    void shouldSendGossipEntriesToRandomlySelectedActivePeer() throws Exception {
      List<Integer> randomBounds = new CopyOnWriteArrayList<>();
      nodeA.setRand(
          () ->
              new RandomGenerator() {
                @Override
                public long nextLong() {
                  return 0;
                }

                @Override
                public int nextInt(int bound) {
                  randomBounds.add(bound);
                  return 0; // Return index 0 deterministically
                }
              });

      NetworkAddress peer1 = new NetworkAddress("127.0.0.1", 8002);
      NetworkAddress peer2 = new NetworkAddress("127.0.0.1", 8003);

      CountDownLatch deliveryLatch = new CountDownLatch(1);
      AtomicReference<Serializable> receivedPayload = new AtomicReference<>();

      try (InMemoryNetworkTransport t1 = new InMemoryNetworkTransport(peer1);
          InMemoryNetworkTransport t2 = new InMemoryNetworkTransport(peer2)) {

        t1.start(
            (from, msg) -> {
              receivedPayload.set(msg);
              deliveryLatch.countDown();
            });
        t2.start(
            (from, msg) -> {
              receivedPayload.set(msg);
              deliveryLatch.countDown();
            });

        nodeA.start(List.of(peer1, peer2), 1000);
        nodeA.gossipRound(); // Trigger execution frame explicitly

        boolean received = deliveryLatch.await(2, TimeUnit.SECONDS);
        assertThat(received).isTrue();
        assertThat(randomBounds.get(0)).isEqualTo(2);
        assertThat(receivedPayload.get()).isInstanceOf(GossipEntry[].class);
      }
    }
  }

  @Nested
  class DynamicDiscoveryAndMembership {

    @Test
    void shouldDiscoverNewPeerIndirectlyViaAntiEntropyGossip() throws IOException {
      NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
      NetworkAddress addrC = new NetworkAddress("127.0.0.1", 8003);
      nodeA.start(List.of(addrB), 1000);
      // Construct state update from B containing knowledge of C
      GossipEntry[] stateFromB = {
        new GossipEntry(addrB, 1, true, mutableClock.millis(), "B payload"),
        new GossipEntry(addrC, 1, true, mutableClock.millis(), "C payload")
      };
      nodeA.routeIncomingMessage(addrB, stateFromB);
      Map<NetworkAddress, GossipEntry> clusterStateA = nodeA.getClusterState();
      assertThat(clusterStateA).containsKey(addrC);
      assertThat(clusterStateA.get(addrC).active()).isTrue();
    }

    @Test
    void shouldPropagateTombstonesTransitivelyAcrossNodes() throws IOException {
      NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
      NetworkAddress addrC = new NetworkAddress("127.0.0.1", 8003);
      nodeA.start(List.of(addrB), 1000);
      // Node A first learns about C as active
      GossipEntry[] activeState = {new GossipEntry(addrC, 1, true, mutableClock.millis(), "Data")};
      nodeA.routeIncomingMessage(addrB, activeState);
      assertThat(nodeA.getClusterState().get(addrC).active()).isTrue();
      // Node B sends an advanced version indicating Node C is DEAD (tombstoned)
      GossipEntry[] tombstoneState = {
        new GossipEntry(addrC, 2, false, mutableClock.millis(), null)
      };
      nodeA.routeIncomingMessage(addrB, tombstoneState);
      Map<NetworkAddress, GossipEntry> clusterStateA = nodeA.getClusterState();
      assertThat(clusterStateA.get(addrC).active()).isFalse();
      assertThat(clusterStateA.get(addrC).version()).isEqualTo(2);
    }
  }

  // --- Clean Testing Support Utilities (Zero-Reflection) ---
  private static class TestClock extends Clock {
    private Instant now;

    public TestClock(Instant initial) {
      this.now = initial;
    }

    public void forwardMillis(long ms) {
      this.now = this.now.plusMillis(ms);
    }

    @Override
    public long millis() {
      return now.toEpochMilli();
    }

    @Override
    public Instant instant() {
      return now;
    }

    @Override
    public ZoneId getZone() {
      return ZoneId.of("UTC");
    }

    @Override
    public Clock withZone(ZoneId zone) {
      return this;
    }
  }

  private static class ManualScheduledExecutor implements ScheduledExecutorService {
    @Override
    public ScheduledFuture schedule(Runnable command, long delay, TimeUnit unit) {
      return null;
    }

    @Override
    public <V> ScheduledFuture<V> schedule(Callable<V> callable, long delay, TimeUnit unit) {
      return null;
    }

    @Override
    public ScheduledFuture<?> scheduleAtFixedRate(
        Runnable command, long initialDelay, long period, TimeUnit unit) {
      return null;
    }

    @Override
    public ScheduledFuture<?> scheduleWithFixedDelay(
        Runnable command, long initialDelay, long delay, TimeUnit unit) {
      return null;
    }

    @Override
    public void shutdown() {}

    @Override
    public List<Runnable> shutdownNow() {
      return List.of();
    }

    @Override
    public boolean isShutdown() {
      return false;
    }

    @Override
    public boolean isTerminated() {
      return false;
    }

    @Override
    public boolean awaitTermination(long timeout, TimeUnit unit) throws InterruptedException {
      return false;
    }

    @Override
    public <T> Future<T> submit(Callable<T> task) {
      return null;
    }

    @Override
    public <T> Future<T> submit(Runnable task, T result) {
      return null;
    }

    @Override
    public ScheduledFuture submit(Runnable task) {
      return null;
    }

    @Override
    public <T> List<Future<T>> invokeAll(Collection<? extends Callable<T>> tasks)
        throws InterruptedException {
      return List.of();
    }

    @Override
    public <T> List<Future<T>> invokeAll(
        Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
        throws InterruptedException {
      return List.of();
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks)
        throws InterruptedException, ExecutionException {
      return null;
    }

    @Override
    public <T> T invokeAny(Collection<? extends Callable<T>> tasks, long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      return null;
    }

    @Override
    public void execute(Runnable command) {}
  }
}
