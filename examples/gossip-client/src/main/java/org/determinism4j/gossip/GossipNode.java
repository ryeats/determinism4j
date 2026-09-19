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
import java.time.Clock;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

// TODO SLF4j
// TODO payload update callback
// TODO test payload as an array of hashcodes for incremental updates for CDRTs
// TODO subset clusters
// TODO exclusion, inclusion advertise what types of clusters this node can be a part of
// TODO what if something is hogging the connection
// https://www.hashicorp.com/en/resources/everybody-talks-gossip-serf-memberlist-raft-swim-hashicorp-consul
// TODO memberlist notifications, indirect probe, refute false suspicion, anti-entropy,
// self-awareness, dogpile
// TODO Vivaldi round-trip-matrix
public class GossipNode implements AutoCloseable {

  private final NetworkAddress localAddress;
  private final ConcurrentHashMap<NetworkAddress, GossipEntry> clusterState =
      new ConcurrentHashMap<>();
  private final NetworkTransport transport;
  private final ScheduledExecutorService scheduler;
  private final ConcurrentHashMap<Class<?>, List<Consumer<Serializable>>> appListeners =
      new ConcurrentHashMap<>();
  private Clock clock = Clock.systemUTC();
  private Supplier<RandomGenerator> rand = ThreadLocalRandom::current;

  private static final long FAILURE_THRESHOLD_MS = 10_000;

  public GossipNode(NetworkAddress localAddress, NetworkTransport transport) {
    this.localAddress = localAddress;
    this.transport = transport;
    this.scheduler =
        Executors.newScheduledThreadPool(1, Thread.ofVirtual().name("gossip-ticker").factory());
  }

  public void start(List<NetworkAddress> seeds, long intervalMs) throws IOException {
    clusterState.put(localAddress, new GossipEntry(localAddress, 1, true, clock.millis(), ""));

    for (NetworkAddress seed : seeds) {
      if (!seed.equals(localAddress)) {
        clusterState.putIfAbsent(seed, new GossipEntry(seed, 0, true, clock.millis(), null));
      }
    }

    this.transport.start(this::routeIncomingMessage);

    scheduler.scheduleAtFixedRate(this::gossipRound, intervalMs, intervalMs, TimeUnit.MILLISECONDS);
    scheduler.scheduleAtFixedRate(
        this::checkFailures, intervalMs * 2, intervalMs * 2, TimeUnit.MILLISECONDS);
  }

  @SuppressWarnings("unchecked")
  public <T extends Serializable> void registerPayloadListener(
      Class<T> type, Consumer<T> listener) {
    appListeners
        .computeIfAbsent(type, k -> new CopyOnWriteArrayList<>())
        .add((Consumer<Serializable>) listener);
  }

  public void sendApplicationMessage(NetworkAddress target, Serializable payload)
      throws IOException {
    if (payload instanceof GossipEntry[]) {
      throw new IllegalArgumentException("Reserved routing entity.");
    }
    transport.sendMessage(target, payload);
  }

  public long vectorClock() {
    return clusterState.values().stream().mapToLong(GossipEntry::version).sum();
  }

  public void updateLocalPayload(Serializable newPayload) {
    clusterState.compute(
        localAddress,
        (addr, existing) -> {
          long nextVersion = (existing == null) ? 1 : existing.version() + 1;
          return new GossipEntry(localAddress, nextVersion, true, clock.millis(), newPayload);
        });
  }

  public Map<NetworkAddress, GossipEntry> getClusterState() {
    return Map.copyOf(clusterState);
  }

  private void routeIncomingMessage(NetworkAddress from, Serializable message) {
    if (message instanceof GossipEntry[] entries) {
      mergeState(entries);
      touchNode(from);
      return;
    }

    if (message != null) {
      List<Consumer<Serializable>> listeners = appListeners.get(message.getClass());
      if (listeners != null) {
        for (Consumer<Serializable> listener : listeners) {
          Thread.ofVirtual().start(() -> listener.accept(message));
        }
      }
    }
  }

  private void gossipRound() {
    // Only target active nodes
    List<NetworkAddress> activePeers =
        clusterState.values().stream()
            .filter(entry -> entry.active() && !entry.address().equals(localAddress))
            .map(GossipEntry::address)
            .toList();

    if (activePeers.isEmpty()) return;

    NetworkAddress target = activePeers.get(rand.get().nextInt(activePeers.size()));
    try {
      transport.sendMessage(target, clusterState.values().toArray(GossipEntry[]::new));
    } catch (IOException ignored) {
    }
  }

  private void mergeState(GossipEntry[] remoteEntries) {
    for (GossipEntry remote : remoteEntries) {
      if (remote == null) continue;
      clusterState.compute(
          remote.address(),
          (addr, local) -> {
            if (local == null) return remote;

            if (remote.version() > local.version()) return remote;

            if (remote.version() == local.version()) {
              if (remote.lastUpdated() > local.lastUpdated()) {
                return remote;
              }
            }
            return local;
          });
    }
  }

  private void touchNode(NetworkAddress address) {
    clusterState.computeIfPresent(
        address,
        (addr, existing) ->
            new GossipEntry(
                existing.address(),
                existing.version(),
                existing.active(),
                clock.millis(),
                existing.payload()));
  }

  private void checkFailures() {
    long now = clock.millis();
    for (GossipEntry entry : clusterState.values()) {
      if (entry.address().equals(localAddress) || !entry.active()) continue;

      if (now - entry.lastUpdated() > FAILURE_THRESHOLD_MS) {
        clusterState.compute(
            entry.address(),
            (addr, existing) -> {
              if (existing != null && existing.active()) {
                System.out.println(
                    ">>> ["
                        + localAddress.port()
                        + "] Timeout detected! Tombstoning node: "
                        + entry.address().port());
                // Bump version to force the tombstone (active=false) to win across the cluster
                return new GossipEntry(
                    existing.address(), existing.version() + 1, false, now, null);
              }
              return existing;
            });
      }
    }
  }

  @Override
  public void close() throws Exception {
    scheduler.shutdown();
    transport.close();
  }

  @Override
  public String toString() {
    return "GossipNode{" + "localAddress=" + localAddress + ", clusterState=" + clusterState + '}';
  }

  public void setClock(Clock clock) {
    this.clock = clock;
  }

  public void setRand(Supplier<RandomGenerator> rand) {
    this.rand = rand;
  }
}
