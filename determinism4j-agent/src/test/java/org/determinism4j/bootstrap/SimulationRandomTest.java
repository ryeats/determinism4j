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
package org.determinism4j.bootstrap;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;
import org.junit.jupiter.api.Test;

class SimulationRandomTest {

  @Test
  void random() {
    SimulationRandom.reset();
    int first = new Random().nextInt();
    int second = new Random().nextInt();
    SimulationRandom.reset();
    int resetFirst = new Random().nextInt();
    int restSecond = new Random().nextInt();
    assertThat(first).isEqualTo(resetFirst);
    assertThat(second).isEqualTo(restSecond);
  }

  @Test
  void threadLocalRandom() {
    SimulationRandom.reset();
    int first = ThreadLocalRandom.current().nextInt();
    int second = ThreadLocalRandom.current().nextInt();
    SimulationRandom.reset();
    int resetFirst = ThreadLocalRandom.current().nextInt();
    int restSecond = ThreadLocalRandom.current().nextInt();
    assertThat(first).isEqualTo(resetFirst);
    assertThat(second).isEqualTo(restSecond);
  }
}
