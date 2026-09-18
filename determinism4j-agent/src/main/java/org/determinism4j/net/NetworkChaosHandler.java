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

import java.net.SocketException;
import java.net.SocketOptions;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.function.Supplier;
import org.determinism4j.sim.chaos.ChaosBuilder;

// TODO we don't have an idea of what constitutes a host so we can't cause network isolation
public class NetworkChaosHandler implements BindHandler {
  private final Supplier<ChaosBuilder> chaosBuilderFactory;
  private final Map<Integer, List<Future<Void>>> chaosCleanup = new HashMap<>();

  public NetworkChaosHandler(Supplier<ChaosBuilder> chaosBuilderFactory) {
    this.chaosBuilderFactory = chaosBuilderFactory;
  }

  @Override
  public void bind(int port, InVmSocketImpl impl) {
    List<Future<Void>> closeableList = new ArrayList<>();
    closeableList.add(
        chaosBuilderFactory
            .get()
            .discrete(0, impl.profile().latencyMs() >> 1, impl.profile().latencyMs())
            .trigger(
                (i) -> {
                  impl.profile().setJitterMs(i);
                })
            .getter(() -> impl.profile().jitterMs())
            .register());
    try {
      int soTimeout = (int) impl.getOption(SocketOptions.SO_TIMEOUT);
      if (soTimeout != 0) {
        closeableList.add(
            chaosBuilderFactory
                .get()
                .discrete(0, soTimeout, soTimeout * 2)
                .trigger(
                    (i) -> {
                      impl.profile().setLatencyMs(i);
                    })
                .getter(() -> impl.profile().latencyMs())
                .register());
      }
    } catch (SocketException ignore) {
    }

    if (impl.canAccept()) {
      closeableList.add(
          chaosBuilderFactory
              .get()
              .discrete(false)
              .trigger(impl::setCanAccept)
              .defaultValue(true)
              .register());
    }
    closeableList.add(
        chaosBuilderFactory
            .get()
            .trigger(
                () -> {
                  try {
                    impl.close();
                  } catch (Exception ignore) {
                  }
                })
            .register());
    chaosCleanup.put(port, closeableList);
  }

  @Override
  public void unbind(int port) {
    List<Future<Void>> cancelList = chaosCleanup.get(port);
    if (cancelList != null) {
      for (Future<Void> toCancel : cancelList) {
        try {
          toCancel.cancel(true);
        } catch (Exception ignore) {

        }
      }
    }
  }
}
