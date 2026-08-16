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
package org.determinism.bootstrap;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

import java.util.concurrent.atomic.AtomicLong;

public class SimulationTime {
  //TODO why does this have to be public??
  public static final AtomicLong TIME = timeInstance();
  public static Long EPOCH_TIME = 1857791008445L;
  public static final Clock CLOCK = new SimulationClock(SimulationTime::onInstantNow);


  private static AtomicLong timeInstance() {
    try {
      String seedStr = System.getProperty("epochTime");
      if (seedStr != null) {
        EPOCH_TIME = Long.parseLong(seedStr);
      } else {
        EPOCH_TIME = 1857791008445L;
      }
    } catch (NumberFormatException e) {
      EPOCH_TIME = 1857791008445L;
    }
    // There are multiple versions of this class loaded, but we only want one instance of TIME
    // If this is being called by the boot classloader
    if (SimulationTime.class.getClassLoader() == null) {
      return new AtomicLong(EPOCH_TIME);
    }
    // otherwise, this is the system classloader instance, so try to get TIME from the boot instance
    // classloader one.
    try {
      Class<?> bootClazz = Class.forName(SimulationTime.class.getCanonicalName(), true, null);
      return (AtomicLong) bootClazz.getField("TIME").get(null);
    } catch (ClassNotFoundException | IllegalAccessException | NoSuchFieldException e) {
      //      e.printStackTrace();
    }
    return new AtomicLong(EPOCH_TIME);
  }

  public static void nextEpoch() {
    EPOCH_TIME = TIME.get();
  }



  public static long onCurrentTimeMillis() {
    return TIME.get();
  }

  public static long onNanoTime() {
    return TIME.get() * 1000000;
  }

  public static Instant onInstantNow() {
    return Instant.ofEpochMilli(TIME.get());
  }

  public static Clock getClock() {
    return CLOCK;
  }

  public static void advanceClock(Duration duration)
  {
    TIME.addAndGet(duration.toMillis());
  }
  public static void reset() {
    TIME.set(EPOCH_TIME);
  }


}
