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
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class GossipPropertyTest {

  private final List<GossipNode> clusterNodes = new CopyOnWriteArrayList<>();
  private final Map<NetworkAddress, InMemoryNetworkTransport> transports =
      new ConcurrentHashMap<>();

  @BeforeEach
  void setUp() {
    InMemoryNetworkTransport.clearNetwork();
  }

  @AfterEach
  void tearDown() {
    // Shutdown all active background thread pools cleanly
    clusterNodes.forEach(
        node -> {
          try {
            node.close();
          } catch (Exception ignored) {
          }
        });
    InMemoryNetworkTransport.clearNetwork();
    clusterNodes.clear();
    transports.clear();
  }

  @Test
  void shouldPropagateDataPayloadsAndDiscoverFullMeshTransitively() throws Exception {
    // Properties under test:
    // 1. In a connected graph, updates on any random node spread to ALL nodes eventually.
    // 2. Nodes discover unlisted peers through transitively received state arrays.

    int clusterSize = 5;
    List<NetworkAddress> addresses = new ArrayList<>();
    for (int i = 0; i < clusterSize; i++) {
      addresses.add(new NetworkAddress("127.0.0.1", 9000 + i));
    }

    // Spin up nodes connected ONLY in a minimal line/ring topology: Node i -> Node (i+1)
    // No node is provided a full seed directory at startup!
    for (int i = 0; i < clusterSize; i++) {
      NetworkAddress currentAddr = addresses.get(i);
      NetworkAddress nextSeed = addresses.get((i + 1) % clusterSize);

      InMemoryNetworkTransport transport = new InMemoryNetworkTransport(currentAddr);
      transports.put(currentAddr, transport);

      GossipNode node = new GossipNode(currentAddr, transport);
      node.setFailureThresholdMs(1000);
      clusterNodes.add(node);

      // Launch active real background gossip loop threads matching production configurations
      node.start(List.of(nextSeed), 50); // Aggressive 50ms interval passes
    }

    // Modify a payload exclusively on Node 0
    String targetPayload = "Property-Marker-Data-" + System.nanoTime();
    GossipNode initiatorNode = clusterNodes.get(0);
    initiatorNode.updateLocalPayload(targetPayload);

    // Awaitility Property Assertion: The total cluster must reach full convergence automatically
    await()
        .atMost(5, TimeUnit.SECONDS)
        .pollInterval(100, TimeUnit.MILLISECONDS)
        .untilAsserted(
            () -> {
              for (GossipNode targetNode : clusterNodes) {
                Map<NetworkAddress, GossipEntry> currentView = targetNode.getClusterState();

                // Property 1 Check: Does every single node discover the complete cluster map?
                assertThat(currentView).hasSize(clusterSize);

                // Property 2 Check: Did the updated application state travel cleanly across the
                // graph hops?
                GossipEntry entryForNodeZero = currentView.get(addresses.get(0));
                assertThat(entryForNodeZero).isNotNull();
                assertThat(entryForNodeZero.payload()).isEqualTo(targetPayload);
                assertThat(entryForNodeZero.active()).isTrue();
              }
            });
  }

  @Test
  void shouldTransitivelyDisseminatePeersTombstonesWhenNodeFails() throws Exception {
    // Properties under test:
    // 1. When an active node severs its link, adjacent nodes detect the failure time constraint
    // gap.
    // 2. The resulting generated tombstone spreads across remaining active nodes via normal gossip
    // rounds.

    NetworkAddress addrA = new NetworkAddress("127.0.0.1", 8001);
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
    NetworkAddress addrC = new NetworkAddress("127.0.0.1", 8003);

    // Chain layout: A <-> B <-> C
    GossipNode nodeA = createRunningNode(addrA, List.of(addrB));
    GossipNode nodeB = createRunningNode(addrB, List.of(addrA, addrC));
    GossipNode nodeC = createRunningNode(addrC, List.of(addrB));

    // Use Awaitility to guarantee the initial 3-node system discovers each other first
    await()
        .atMost(2, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(nodeA.getClusterState()).hasSize(3);
              assertThat(nodeC.getClusterState()).hasSize(3);
            });

    // Crash Node C explicitly by isolating its network transport layer completely
    InMemoryNetworkTransport transportC = transports.get(addrC);
    transportC.close(); // Node C goes dark and breaks network wire availability slots

    // Awaitility Property Assertion: Node A must find out Node C died completely transitively from
    // Node B
    await()
        .atMost(15, TimeUnit.SECONDS) // Accommodates the 10,000ms node timeout duration threshold
        .pollInterval(200, TimeUnit.MILLISECONDS)
        .untilAsserted(
            () -> {
              Map<NetworkAddress, GossipEntry> viewFromA = nodeA.getClusterState();

              assertThat(viewFromA).containsKey(addrC);
              GossipEntry recordCInA = viewFromA.get(addrC);

              // Assert the state mutation properties passed across the mesh
              assertThat(recordCInA.active())
                  .as("Tombstone state check failed to travel transitively to Node A")
                  .isFalse();

              assertThat(recordCInA.version())
                  .as("The tombstone should have incremented the version clock baseline layer")
                  .isGreaterThanOrEqualTo(2);
            });
  }

  @Test
  void shouldHealAndConvergeAfterNetworkPartitionIsResolved() throws Exception {
    NetworkAddress addrA = new NetworkAddress("127.0.0.1", 9101);
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", 9102);
    NetworkAddress addrC = new NetworkAddress("127.0.0.1", 9103);
    NetworkAddress addrD = new NetworkAddress("127.0.0.1", 9104);

    GossipNode nodeA = createRunningNode(addrA, List.of(addrB, addrC));
    GossipNode nodeB = createRunningNode(addrB, List.of(addrA, addrD));
    GossipNode nodeC = createRunningNode(addrC, List.of(addrA, addrD));
    GossipNode nodeD = createRunningNode(addrD, List.of(addrB, addrC));

    // Wait for cluster health to stabilize
    await()
        .atMost(3, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              assertThat(nodeA.getClusterState()).hasSize(4);
              assertThat(nodeD.getClusterState()).hasSize(4);
            });

    // Activate Partition Isolation: Sever connections between [A,B] and [C,D]
    transports.get(addrA).blockTrafficTo(addrC);
    transports.get(addrA).blockTrafficTo(addrD);
    transports.get(addrB).blockTrafficTo(addrC);
    transports.get(addrB).blockTrafficTo(addrD);
    transports.get(addrC).blockTrafficTo(addrA);
    transports.get(addrC).blockTrafficTo(addrB);
    transports.get(addrD).blockTrafficTo(addrA);
    transports.get(addrD).blockTrafficTo(addrB);

    // Mutate states concurrently inside their respective isolated bubbles
    nodeA.updateLocalPayload("Data-From-Split-One");
    nodeD.updateLocalPayload("Data-From-Split-Two");

    // Verify side changes stay bounded inside the splits and don't leak across
    Thread.sleep(300);
    assertThat(nodeA.getClusterState().get(addrD).payload()).isNotEqualTo("Data-From-Split-Two");
    assertThat(nodeD.getClusterState().get(addrA).payload()).isNotEqualTo("Data-From-Split-One");

    // Heal the partition
    transports.get(addrA).allowTrafficTo(addrC);
    transports.get(addrA).allowTrafficTo(addrD);
    transports.get(addrB).allowTrafficTo(addrC);
    transports.get(addrB).allowTrafficTo(addrD);
    transports.get(addrC).allowTrafficTo(addrA);
    transports.get(addrC).allowTrafficTo(addrB);
    transports.get(addrD).allowTrafficTo(addrA);
    transports.get(addrD).allowTrafficTo(addrB);

    // Property Verification: The entire cluster must heal and achieve full state consensus
    // automatically
    await()
        .atMost(5, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              for (GossipNode node : List.of(nodeA, nodeB, nodeC, nodeD)) {
                Map<NetworkAddress, GossipEntry> state = node.getClusterState();
                assertThat(state.get(addrA).payload()).isEqualTo("Data-From-Split-One");
                assertThat(state.get(addrD).payload()).isEqualTo("Data-From-Split-Two");
              }
            });
  }

  @Test
  void shouldDeterministicallyResolveConcurrentConflictingUpdatesUsingVersionsAndTimestamps()
      throws Exception {
    // Properties under test (Reconciliation Invariance):
    // If two different updates arrive in arbitrary orders across the system:
    // 1. Higher version vector always wins.
    // 2. If version matches, the higher wall-clock physical timestamp ALWAYS breaks ties.

    NetworkAddress addrA = new NetworkAddress("127.0.0.1", 9201);
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", 9202);

    GossipNode nodeA = createRunningNode(addrA, List.of(addrB));
    GossipNode nodeB = createRunningNode(addrB, List.of(addrA));

    await()
        .atMost(2, TimeUnit.SECONDS)
        .untilAsserted(() -> assertThat(nodeA.getClusterState()).hasSize(2));

    // Construct two variants of updates for a phantom node X
    NetworkAddress addrX = new NetworkAddress("127.0.0.1", 9999);

    long earlyTime = System.currentTimeMillis();
    long laterTime = earlyTime + 10_000;

    GossipEntry updateStale = new GossipEntry(addrX, 10, true, earlyTime, "Stale-Data");
    GossipEntry updateWinner = new GossipEntry(addrX, 10, true, laterTime, "Winner-Data");

    // Interleave payload entry paths concurrently to stress test race paths:
    // Feed the winner to Node A, and the stale update to Node B
    transports.get(addrA).sendMessage(addrA, new GossipEntry[] {updateWinner});
    transports.get(addrB).sendMessage(addrB, new GossipEntry[] {updateStale});

    // Awaitility Assertion: Even though nodes started out processing conflicting data variants,
    // the background anti-entropy sync loops must reconcile both onto the definitive Winner
    // payload.
    await()
        .atMost(4, TimeUnit.SECONDS)
        .untilAsserted(
            () -> {
              Map<NetworkAddress, GossipEntry> viewA = nodeA.getClusterState();
              Map<NetworkAddress, GossipEntry> viewB = nodeB.getClusterState();

              assertThat(viewA.get(addrX).payload()).isEqualTo("Winner-Data");
              assertThat(viewB.get(addrX).payload()).isEqualTo("Winner-Data");
            });
  }

  // --- High-Performance Automation Factories ---

  private GossipNode createRunningNode(NetworkAddress addr, List<NetworkAddress> seeds)
      throws IOException {
    InMemoryNetworkTransport transport = new InMemoryNetworkTransport(addr);
    transports.put(addr, transport);

    GossipNode node = new GossipNode(addr, transport);
    node.setFailureThresholdMs(1000);
    clusterNodes.add(node);
    node.start(seeds, 100); // 100ms cycle updates
    return node;
  }
}
