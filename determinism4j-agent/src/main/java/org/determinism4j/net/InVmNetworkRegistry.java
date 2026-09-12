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

public class InVmNetworkRegistry {
  // Maps a port number to the SocketImpl listening on it
  private static final Map<Integer, InVmSocketImpl> registry = new ConcurrentHashMap<>();
  private static NetworkProfile defaultNetworkProfile = new NetworkProfile(100, 50, .05, 1460);
  private static BindHandler bindHandler = new NOOP();

  public static void bind(int port, InVmSocketImpl impl) {
    if (registry.putIfAbsent(port, impl) != null) {
      throw new RuntimeException("Port already in use: " + port);
    }
    bindHandler.bind(port, impl);
  }

  public static void unbind(int port) {
    registry.remove(port);
    bindHandler.unbind(port);
  }

  public static InVmSocketImpl fetchServer(int port) throws InterruptedException {
    InVmSocketImpl socketImpl = registry.get(port);
    if (socketImpl.canAccept()) {
      Thread.sleep(socketImpl.profile().latencyMs());
      return socketImpl;
    } else {
      return null;
    }
  }

  public static void broadcastUpdate(int latency, int jitter, double loss, int maxSegmentSize) {
    setDefaultNetworkProfile(new NetworkProfile(latency, jitter, loss, maxSegmentSize));
    for (InVmSocketImpl socket : registry.values()) {
      socket.setProfile(defaultNetworkProfile());
    }
    System.out.printf("Network change: Delay=%dms, Loss=%.1f%%%n", latency, loss * 100);
  }

  public static NetworkProfile defaultNetworkProfile() {
    return defaultNetworkProfile;
  }

  public static void setDefaultNetworkProfile(NetworkProfile defaultNetworkProfile) {
    InVmNetworkRegistry.defaultNetworkProfile = defaultNetworkProfile;
  }

  public static void setBindHandler(BindHandler bindHandler) {
    InVmNetworkRegistry.bindHandler = bindHandler;
  }

  private static class NOOP implements BindHandler {
    @Override
    public void bind(int port, InVmSocketImpl impl) {}

    @Override
    public void unbind(int port) {}
  }
}
