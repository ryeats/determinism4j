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

import java.io.IOException;
import java.io.Serializable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.BiConsumer;

public class InMemoryNetworkTransport implements NetworkTransport {
  private static final ConcurrentHashMap<NetworkAddress, InMemoryNetworkTransport> networkWire =
      new ConcurrentHashMap<>();

  // Add a thread-safe set to track blacklisted peer destinations for partitions
  private final java.util.Set<NetworkAddress> firewalledPeers =
      java.util.concurrent.ConcurrentHashMap.newKeySet();

  private final NetworkAddress localAddress;
  private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
  private BiConsumer<NetworkAddress, Serializable> dispatcher;
  private volatile boolean running = true;

  public InMemoryNetworkTransport(NetworkAddress localAddress) {
    this.localAddress = localAddress;
    networkWire.put(localAddress, this);
  }

  public void blockTrafficTo(NetworkAddress peer) {
    firewalledPeers.add(peer);
  }

  public void allowTrafficTo(NetworkAddress peer) {
    firewalledPeers.remove(peer);
  }

  @Override
  public void start(BiConsumer<NetworkAddress, Serializable> messageDispatcher) throws IOException {
    this.dispatcher = messageDispatcher;
  }

  @Override
  public void sendMessage(NetworkAddress target, Serializable message) throws IOException {
    if (!running) {
      throw new IOException("Transport closed.");
    }

    // Firewall Assertion Check
    if (firewalledPeers.contains(target)) {
      throw new IOException("Firewall dropped packet packet payload to: " + target);
    }

    InMemoryNetworkTransport remoteTransport = networkWire.get(target);
    if (remoteTransport == null || !remoteTransport.running) {
      throw new IOException("Target node unreachable: " + target);
    }

    executor.submit(
        () -> {
          // Reverse Partition Check: Ensure target hasn't blocked us either
          if (!remoteTransport.firewalledPeers.contains(localAddress)
              && remoteTransport.dispatcher != null) {
            remoteTransport.dispatcher.accept(localAddress, message);
          }
        });
  }

  @Override
  public void close() throws Exception {
    this.running = false;
    networkWire.remove(localAddress);
    executor.shutdownNow();
  }

  public static void clearNetwork() {
    networkWire.clear();
  }

  public static void registerNodeForTest(NetworkAddress addr, InMemoryNetworkTransport transport) {
    networkWire.put(addr, transport);
  }
}
