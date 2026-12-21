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
import static org.awaitility.Awaitility.await;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

// TODO fix this so that the tests execute with the determinstic agent
// TODO add chaos to the network
// TODO create a chaos specifically for gossip that causes partitions
class TcpGossipPropertySim {

  private final List<GossipNode> clusterNodes = new CopyOnWriteArrayList<>();
  private final List<ScheduledExecutorService> schedulers = new CopyOnWriteArrayList<>();
  private final List<TcpNetworkTransport> activeTransports = new CopyOnWriteArrayList<>();

  @BeforeEach
  void setUp() {
    clusterNodes.clear();
    schedulers.clear();
    activeTransports.clear();
  }

  @AfterEach
  void tearDown() {
    // Tear down nodes and real sockets cleanly
    clusterNodes.forEach(
        node -> {
          try {
            node.close();
          } catch (Exception ignored) {
          }
        });
    activeTransports.forEach(
        transport -> {
          try {
            transport.close();
          } catch (Exception ignored) {
          }
        });
    schedulers.forEach(ScheduledExecutorService::shutdownNow);
  }

  @Test
  void shouldPropagateDataPayloadsAndDiscoverFullMeshViaRealTcpSockets() throws Exception {
    int clusterSize = 4;
    List<NetworkAddress> addresses = new ArrayList<>();

    // Dynamically find free ephemeral loopback ports
    for (int i = 0; i < clusterSize; i++) {
      addresses.add(new NetworkAddress("127.0.0.1", getFreePort()));
    }

    // Connect nodes in a minimal logical ring topology: Node 0 -> Node 1 -> Node 2 -> Node 3 ->
    // Node 0
    for (int i = 0; i < clusterSize; i++) {
      NetworkAddress currentAddr = addresses.get(i);
      NetworkAddress nextSeed = addresses.get((i + 1) % clusterSize);

      TcpNetworkTransport transport = new TcpNetworkTransport(currentAddr);
      activeTransports.add(transport);

      ScheduledExecutorService executor =
          Executors.newSingleThreadScheduledExecutor(
              Thread.ofVirtual().name("tcp-gossip-pool-" + i).factory());
      schedulers.add(executor);

      // Pass a low 500ms failure threshold to accelerate real-network testing speeds
      GossipNode node = new GossipNode(currentAddr, transport);
      node.setFailureThresholdMs(500);
      node.setScheduler(executor);
      clusterNodes.add(node);

      node.start(List.of(nextSeed), 40); // 40ms rapid gossip intervals
    }

    // Mutate a payload exclusively on Node 0
    String targetPayload = "TCP-Property-Payload-" + System.nanoTime();
    clusterNodes.get(0).updateLocalPayload(targetPayload);

    // Awaitility Assertion: Real TCP push-pull streams must pass data and discover the full mesh
    await()
        .atMost(6, TimeUnit.SECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .untilAsserted(
            () -> {
              for (GossipNode targetNode : clusterNodes) {
                Map<NetworkAddress, GossipEntry> currentView = targetNode.getClusterState();

                // Verify every node transitively discovered all other nodes in the network ring
                assertThat(currentView).hasSize(clusterSize);

                // Verify the application layer update propagated everywhere
                GossipEntry entryForNodeZero = currentView.get(addresses.get(0));
                assertThat(entryForNodeZero).isNotNull();
                assertThat(entryForNodeZero.payload()).isEqualTo(targetPayload);
                assertThat(entryForNodeZero.active()).isTrue();
              }
            });
  }

  @Test
  void shouldTransitvelDisseminatePeersTombstonesWhenTcpNodeIsTerminated() throws Exception {
    NetworkAddress addrA = new NetworkAddress("127.0.0.1", getFreePort());
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", getFreePort());
    NetworkAddress addrC = new NetworkAddress("127.0.0.1", getFreePort());

    // Linear layout chain via seeds: A <-> B <-> C
    GossipNode nodeA = createRunningNode(addrA, List.of(addrB));
    GossipNode nodeB = createRunningNode(addrB, List.of(addrA, addrC));
    GossipNode nodeC = createRunningNode(addrC, List.of(addrB));

    // Wait for full cluster discovery across the real TCP connections
    await()
        .atMost(4, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(nodeA.getClusterState()).hasSize(3);
              assertThat(nodeC.getClusterState()).hasSize(3);
            });

    // Simulating hard crash: Close Node C's transport and server socket instantly
    System.out.println("[Test] Crashing Node C's network transport stream...");
    nodeC.close();

    // Awaitility Assertion: Node A must find out Node C died transitively through Node B's state
    // merge
    await()
        .atMost(5, TimeUnit.SECONDS) // Transports recover within our customized 500ms limit easily
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .untilAsserted(
            () -> {
              Map<NetworkAddress, GossipEntry> viewFromA = nodeA.getClusterState();

              assertThat(viewFromA).containsKey(addrC);
              GossipEntry recordCInA = viewFromA.get(addrC);

              assertThat(recordCInA.active())
                  .as(
                      "Tombstone failed to propagate transitively down the TCP stream pipeline to Node A")
                  .isFalse();

              assertThat(recordCInA.version())
                  .as("The tombstone should have advanced the version clock tracking layer view")
                  .isGreaterThanOrEqualTo(2);
            });
  }

  @Test
  void shouldAutomaticallyRecoverAndReintegrateNodeAfterTemporaryOfflinePeriod() throws Exception {
    // Properties under test (Self-Healing Recovery Invariance):
    // 1. If an active node crashes or drops offline, the cluster generates a dead tombstone.
    // 2. When the node comes back online, outbound sendMessage passes transparently re-establish
    // channels.
    // 3. The node's incremented recovery version vector overrides the dead tombstone across the
    // entire mesh.

    NetworkAddress addrA = new NetworkAddress("127.0.0.1", getFreePort());
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", getFreePort());

    GossipNode nodeA = createRunningNode(addrA, List.of(addrB));
    GossipNode nodeB = createRunningNode(addrB, List.of(addrA));

    // 1. Wait until initial 2-node cluster is healthy and synchronized
    await()
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(nodeA.getClusterState()).containsKey(addrB);
              assertThat(nodeA.getClusterState().get(addrB).active()).isTrue();
            });

    // 2. Simulate Node B going temporarily offline by completely closing its network stack
    System.out.println("[Test] Severing connection: Node B goes OFFLINE...");
    // Fetch Node B's active transport reference to shut it down
    int indexForB = clusterNodes.indexOf(nodeB);
    TcpNetworkTransport transportB = activeTransports.get(indexForB);
    transportB.close(); // Sockets drop, causing Node A's read loops to trigger failure tear-downs

    // 3. Assert that Node A correctly detects the failure and flags Node B as DEAD via tombstone
    await()
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              Map<NetworkAddress, GossipEntry> stateA = nodeA.getClusterState();
              assertThat(stateA).containsKey(addrB);
              assertThat(stateA.get(addrB).active())
                  .withFailMessage("Node A failed to tombstone the dead node.")
                  .isFalse();
            });

    // 4. Bring Node B back ONLINE (simulate recovery process)
    System.out.println(
        "[Test] Node B is recovering: Restarting its network stack on the same port...");
    TcpNetworkTransport recoveredTransportB = new TcpNetworkTransport(addrB);
    activeTransports.set(indexForB, recoveredTransportB); // swap reference tracking slot

    // Construct a clean, recovered GossipNode replacement reusing the same internal storage maps
    GossipNode recoveredNodeB = new GossipNode(addrB, recoveredTransportB);
    recoveredNodeB.setFailureThresholdMs(500);
    recoveredNodeB.setScheduler(schedulers.get(indexForB));
    clusterNodes.set(indexForB, recoveredNodeB);

    // Activating the node increments its version, producing a fresh live state that overrides the
    // tombstone
    recoveredNodeB.start(List.of(addrA), 40);
    recoveredNodeB.updateLocalPayload("I am back online!");

    // 5. Property Verification: Node A's anti-entropy cycles must transparently reconnect
    //    outbound socket lines, pull the higher version vector, and mark Node B as ACTIVE again.
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              Map<NetworkAddress, GossipEntry> stateA = nodeA.getClusterState();
              Map<NetworkAddress, GossipEntry> stateB = recoveredNodeB.getClusterState();

              // Node A must have marked Node B active again
              assertThat(stateA.get(addrB).active())
                  .as("Cluster failed to clear the tombstone status on node recovery.")
                  .isTrue();

              assertThat(stateA.get(addrB).payload()).isEqualTo("I am back online!");

              // Node B must have pulled Node A's data back cleanly to achieve total consistency
              assertThat(stateB).containsKey(addrA);
              assertThat(stateB.get(addrA).active()).isTrue();
            });

    recoveredNodeB.close();
  }

  // --- Production Simulation Factories ---

  private GossipNode createRunningNode(NetworkAddress addr, List<NetworkAddress> seeds)
      throws IOException {
    TcpNetworkTransport transport = new TcpNetworkTransport(addr);
    activeTransports.add(transport);

    ScheduledExecutorService executor =
        Executors.newSingleThreadScheduledExecutor(
            Thread.ofVirtual().name("tcp-pool-" + addr.port()).factory());
    schedulers.add(executor);

    GossipNode node = new GossipNode(addr, transport);
    node.setFailureThresholdMs(500);
    node.setScheduler(executor);

    clusterNodes.add(node);
    node.start(seeds, 40); // 40ms high-throughput gossip tickers
    return node;
  }

  private int getFreePort() throws IOException {
    try (ServerSocket socket = new ServerSocket(0)) {
      return socket.getLocalPort();
    }
  }
}
