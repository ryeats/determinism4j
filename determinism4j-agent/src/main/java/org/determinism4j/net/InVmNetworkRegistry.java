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
package org.determinism4j.net;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

// TODO connection remote close logic
// TODO connection (local)timeout error logic
// TODO add individual network latency chaos
public class InVmNetworkRegistry {
  // Maps a port number to the SocketImpl listening on it
  private static final Map<Integer, InVmSocketImpl> registry = new ConcurrentHashMap<>();
  private static NetworkProfile defaultNetworkProfile = new NetworkProfile(100, 50, .05, 1460);

  public static void bind(int port, InVmSocketImpl impl) {
    if (registry.putIfAbsent(port, impl) != null) {
      throw new RuntimeException("Port already in use: " + port);
    }
  }

  public static void unbind(int port) {
    registry.remove(port);
  }

  public static InVmSocketImpl fetchServer(int port) {
    InVmSocketImpl socketImpl = registry.get(port);
    if (socketImpl.isServer()) {
      // TODO add connection blocking logic to cause connection timeouts
      // TODO connection failure logic
      return socketImpl;
    } else {
      return null;
    }
  }

  public static void broadcastUpdate(int latency, int jitter, double loss, int maxSegmentSize) {
    for (InVmSocketImpl socket : registry.values()) {
      socket.setProfile(new NetworkProfile(latency, jitter, loss, maxSegmentSize));
    }
    System.out.printf("Network change: Delay=%dms, Loss=%.1f%%%n", latency, loss * 100);
  }

  public static NetworkProfile defaultNetworkProfile() {
    return defaultNetworkProfile;
  }

  public static void setDefaultNetworkProfile(NetworkProfile defaultNetworkProfile) {
    InVmNetworkRegistry.defaultNetworkProfile = defaultNetworkProfile;
  }
}
