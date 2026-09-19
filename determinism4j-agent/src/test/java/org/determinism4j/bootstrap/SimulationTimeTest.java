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

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import org.junit.jupiter.api.Test;

class SimulationTimeTest {

  @Test
  void systemCurrentTimeMillis() {
    SimulationTime.reset();
    assertThat(System.currentTimeMillis()).isEqualTo(1857791008445L);
    SimulationTime.advanceClock(Duration.of(55, ChronoUnit.MILLIS));
    assertThat(System.currentTimeMillis()).isEqualTo(1857791008500L);
  }

  @Test
  void systemNanoTime() {
    SimulationTime.reset();
    assertThat(System.nanoTime()).isEqualTo(1857791008445000000L);
    SimulationTime.advanceClock(Duration.of(55, ChronoUnit.MILLIS));
    assertThat(System.nanoTime()).isEqualTo(1857791008500000000L);
  }

  @Test
  void instantNow() {
    SimulationTime.reset();
    assertThat(Instant.now()).isEqualTo(Instant.ofEpochMilli(1857791008445L));
    SimulationTime.advanceClock(Duration.of(55, ChronoUnit.MILLIS));
    assertThat(Instant.now()).isEqualTo(Instant.ofEpochMilli(1857791008500L));
  }

  @Test
  void instantNowNano() {
    SimulationTime.reset();
    assertThat(Instant.now().getNano()).isEqualTo(445000000);
    SimulationTime.advanceClock(Duration.of(55, ChronoUnit.MILLIS));
    assertThat(Instant.now().getNano()).isEqualTo(500000000);
  }

  @Test
  void systemClock() {
    SimulationTime.reset();
    assertThat(Clock.systemUTC().millis()).isEqualTo(1857791008445L);
    SimulationTime.advanceClock(Duration.of(55, ChronoUnit.MILLIS));
    assertThat(Clock.systemDefaultZone().millis()).isEqualTo(1857791008500L);
  }
}
