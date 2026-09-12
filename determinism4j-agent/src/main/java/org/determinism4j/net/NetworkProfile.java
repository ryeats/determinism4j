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

import java.util.random.RandomGenerator;
import org.determinism4j.bootstrap.SimulationRandom;

public class NetworkProfile {
  int latencyMs;
  int jitterMs;
  double lossRate;
  int maxSegmentSize;
  private static final RandomGenerator rand = SimulationRandom.getRandom();

  public NetworkProfile(int latencyMs, int jitterMs, double lossRate, int maxSegmentSize) {
    this.latencyMs = latencyMs;
    this.jitterMs = jitterMs;
    this.lossRate = lossRate;
    this.maxSegmentSize = maxSegmentSize;
  }

  public long calculateDelay() {
    if (jitterMs <= 0) return latencyMs;
    int variation = rand.nextInt(-jitterMs, jitterMs + 1);
    return Math.max(0, latencyMs + variation);
  }

  public boolean shouldDrop() {
    if (lossRate <= 0.0) return false;
    return rand.nextDouble() < lossRate;
  }

  public int latencyMs() {
    return latencyMs;
  }

  public void setLatencyMs(int latencyMs) {
    this.latencyMs = latencyMs;
  }

  public int jitterMs() {
    return jitterMs;
  }

  public void setJitterMs(int jitterMs) {
    this.jitterMs = jitterMs;
  }

  public double lossRate() {
    return lossRate;
  }

  public void setLossRate(double lossRate) {
    this.lossRate = lossRate;
  }

  public int maxSegmentSize() {
    return maxSegmentSize;
  }

  public void setMaxSegmentSize(int maxSegmentSize) {
    this.maxSegmentSize = maxSegmentSize;
  }
}
