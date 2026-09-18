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

import java.io.BufferedWriter;
import java.io.Closeable;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.LinkedHashMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

public class SimulationMetrics implements Closeable {
  private Path csvPath = Path.of("data.csv");
  private final LinkedHashMap<String, Supplier<?>> metricRegistry = new LinkedHashMap<>();
  private BufferedWriter appender;

  public SimulationMetrics(Path csvPath) {
    this.csvPath = csvPath;
  }

  public SimulationMetrics() {}

  public void record() {
    try {
      appender.write(
          metricRegistry.sequencedValues().stream()
              .map(Supplier<?>::get)
              .map(Object::toString)
              .collect(Collectors.joining(",")));
      appender.newLine();
      appender.flush();
    } catch (IOException e) {
      e.printStackTrace();
    }
  }

  public void registerMetrics(String name, Supplier<?> valueSupplier) {
    metricRegistry.putLast(name, valueSupplier);
    initialize();
  }

  private void initialize() {
    if (!metricRegistry.isEmpty()) {
      if (appender != null) {
        try {
          appender.close();
        } catch (IOException ignore) {
        }
      }
      try (BufferedWriter writer =
          Files.newBufferedWriter(
              csvPath,
              StandardCharsets.UTF_8,
              StandardOpenOption.CREATE,
              StandardOpenOption.WRITE,
              StandardOpenOption.TRUNCATE_EXISTING)) {
        writer.write(String.join(",", metricRegistry.sequencedKeySet()));
        writer.newLine();
        appender =
            Files.newBufferedWriter(
                csvPath,
                StandardCharsets.UTF_8,
                StandardOpenOption.APPEND);
      } catch (IOException e) {
        e.printStackTrace();
      }
    }
  }

  @Override
  public void close() throws IOException {
    appender.close();
  }
}
