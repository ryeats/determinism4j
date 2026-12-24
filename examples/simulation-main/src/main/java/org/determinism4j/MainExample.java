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
package org.determinism4j;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

// run with the following JVM args
// -javaagent:./determinism4j-agent/target/determinism4j-agent-0.1-SNAPSHOT.jar --add-opens
// java.base/java.util=ALL-UNNAMED --add-opens java.base/java.lang=ALL-UNNAMED
public class MainExample {
  static void main(String... args) {
    System.out.println("Hello from the future its " + Instant.now() + " now!");
    System.out.println("Running with args " + List.of(args));
    List<Callable<Void>> tasks =
        IntStream.rangeClosed(1, 10)
            .<Callable<Void>>mapToObj(
                number ->
                    () -> {
                      System.out.println(
                          "Number: " + number + " | Thread: " + Thread.currentThread());
                      return null;
                    })
            .toList();
    ThreadFactory tf = Executors.defaultThreadFactory();
    try (ExecutorService es = Executors.newFixedThreadPool(10, tf)) {
      es.invokeAll(tasks);
      es.shutdown();
      es.awaitTermination(1000, TimeUnit.SECONDS);
    } catch (InterruptedException e) {
      throw new RuntimeException(e);
    }
  }
}
