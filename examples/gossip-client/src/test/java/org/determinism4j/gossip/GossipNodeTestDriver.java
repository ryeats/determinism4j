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

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class GossipNodeTestDriver {

  @Test
  void stateSynchronization() throws Exception {
    System.out.println("=== Starting In-Memory Gossip Network Convergence Test ===");

    // 1. Define network identities
    NetworkAddress addrA = new NetworkAddress("127.0.0.1", 8001);
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
    NetworkAddress addrC = new NetworkAddress("127.0.0.1", 8003);

    // 2. Initialize abstracted mock transports
    NetworkTransport transportA = new InMemoryNetworkTransport(addrA);
    NetworkTransport transportB = new InMemoryNetworkTransport(addrB);
    NetworkTransport transportC = new InMemoryNetworkTransport(addrC);

    // 3. Create Gossip Nodes
    GossipNode nodeA = new GossipNode(addrA, transportA);
    GossipNode nodeB = new GossipNode(addrB, transportB);
    GossipNode nodeC = new GossipNode(addrC, transportC);

    try {
      // 4. Start nodes with a daisy-chain seed topology (A knows B, B knows C)
      // Membership discovery will naturally introduce A to C automatically!
      System.out.println("[Test] Starting nodes and launching ticker cycles...");
      nodeA.start(List.of(addrB), 100); // 100ms gossip rounds
      nodeB.start(List.of(addrC), 100);
      nodeC.start(List.of(addrB), 100);

      // Give them a brief moment to discover each other's addresses
      Thread.sleep(300);

      // 5. Inject a state modification exclusively on Node A
      String freshDataUpdate = "Hello from Node A! Time: " + System.currentTimeMillis();
      System.out.println(
          "\n[Test] Updating Node A's custom payload payload to: '" + freshDataUpdate + "'");
      nodeA.updateLocalPayload(freshDataUpdate);

      // 6. Monitor anti-entropy propagation over time
      System.out.println(
          "[Test] Awaiting natural peer synchronization across virtual thread streams...");
      boolean fullyConverged = false;

      for (int poll = 0; poll < 10; poll++) {
        Thread.sleep(400); // Wait between status snapshots

        Map<NetworkAddress, GossipEntry> stateA = nodeA.getClusterState();
        Map<NetworkAddress, GossipEntry> stateB = nodeB.getClusterState();
        Map<NetworkAddress, GossipEntry> stateC = nodeC.getClusterState();

        System.out.printf("%n--- Poll Layer %d Snapshot ---%n", poll + 1);
        printNodeSummary("Node A", stateA);
        printNodeSummary("Node B", stateB);
        printNodeSummary("Node C", stateC);

        // Check convergence status: Does Node C see Node A's latest updated text string payload?
        GossipEntry entryForAInsideC = stateC.get(addrA);
        if (entryForAInsideC != null && freshDataUpdate.equals(entryForAInsideC.payload())) {
          System.out.println("\n[Success] Node C successfully pulled Node A's updated state!");
          fullyConverged = true;
          break;
        }
      }

      if (fullyConverged) {
        System.out.println("\n=== Test Status: PASSED (Cluster State Converged Successfully) ===");
      } else {
        System.out.println("\n=== Test Status: FAILED (Cluster Timeout Prior to Consistency) ===");
      }

    } finally {
      // Cleanup engine instances
      System.out.println("[Cleanup] Tearing down nodes...");
      nodeA.close();
      nodeB.close();
      nodeC.close();
      InMemoryNetworkTransport.clearNetwork();
    }
  }

  @Test
  void tombstoning() throws Exception {
    System.out.println("=== Starting Gossip Verification Driver ===");

    NetworkAddress addrA = new NetworkAddress("127.0.0.1", 8001);
    NetworkAddress addrB = new NetworkAddress("127.0.0.1", 8002);
    NetworkAddress addrC = new NetworkAddress("127.0.0.1", 8003);

    NetworkTransport transportA = new InMemoryNetworkTransport(addrA);
    NetworkTransport transportB = new InMemoryNetworkTransport(addrB);
    NetworkTransport transportC = new InMemoryNetworkTransport(addrC);

    GossipNode nodeA = new GossipNode(addrA, transportA);
    GossipNode nodeB = new GossipNode(addrB, transportB);
    GossipNode nodeC = new GossipNode(addrC, transportC);

    try {
      System.out.println("\n--- Scenario 1: Convergence & Discovery ---");
      nodeA.start(List.of(addrB), 100);
      nodeB.start(List.of(addrC), 100);
      nodeC.start(List.of(addrA), 100);

      // Allow initial full ring mesh discovery to settle
      Thread.sleep(1500);
      System.out.println("[Status] Initial mesh established. State view from Node A:");
      printNodeSummary("Node A", nodeA.getClusterState());

      System.out.println("\n--- Scenario 2: Node Failure & Tombstone Dissemination ---");
      System.out.println("[Action] Shutting down Node C abruptly...");
      nodeC.close(); // Node C leaves the network wire completely

      System.out.println("[Status] Waiting for failure threshold timeout and propagation loop...");

      boolean tombstonePropagated = false;
      for (int i = 0; i < 12; i++) {
        Thread.sleep(500);

        Map<NetworkAddress, GossipEntry> stateA = nodeA.getClusterState();
        Map<NetworkAddress, GossipEntry> stateB = nodeB.getClusterState();

        System.out.printf("Poles Snapshot #%d:%n", i + 1);
        printNodeSummary("Node A", stateA);
        printNodeSummary("Node B", stateB);

        GossipEntry recordForCInA = stateA.get(addrC);
        if (recordForCInA != null && !recordForCInA.active()) {
          System.out.println(
              "\n[Success] Node A received the tombstone! Node C is marked DEAD via gossip propagation.");
          tombstonePropagated = true;
          break;
        }
      }

      if (tombstonePropagated) {
        System.out.println(
            "\n=== TEST PASSED: Tombstones propagate flawlessly without broadcasts ===");
      } else {
        System.out.println("\n=== TEST FAILED: Tombstone propagation timed out ===");
      }

    } finally {
      nodeA.close();
      nodeB.close();
      InMemoryNetworkTransport.clearNetwork();
    }
  }

  private static void printNodeSummary(String name, Map<NetworkAddress, GossipEntry> state) {
    System.out.print("  " + name + " cluster state: ");
    state.forEach(
        (addr, entry) -> {
          System.out.printf(
              "[%d:%s:v=%d] ", addr.port(), entry.active() ? "ACTIVE" : "DEAD", entry.version());
        });
    System.out.println();
  }
}
