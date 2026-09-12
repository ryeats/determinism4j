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
package org.determinism4j.sim.chaos;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

public class ChaosScheduler implements ChaosTaskRegistry {
  private final ScheduledExecutorService scheduler;
  private final List<Runnable> registry = new ArrayList<>();
  private final RandomGenerator random;
  private Supplier<Boolean> recoveryChecker;

  // Mathematical Non-Uniform Distribution Constants
  private double arrivalRateLambda;
  private double logNormalMu;
  private double logNormalSigma;

  // Concurrency & Interleaving Metrics Tracking
  private final AtomicInteger activeMutationsCount = new AtomicInteger(0);
  private final AtomicInteger globalMaxConcurrentActive = new AtomicInteger(0);

  // EWMA Tuning Parameters
  private final double ewmaAlpha = 0.2;
  private volatile double allowedWaveSizeEwma = 2.0;

  // Passive Cooldown State Guard (fixes the false recovery bug)
  private volatile boolean inRecoveryPhase = false;

  public ChaosScheduler(RandomGenerator random, double intensity) {
    this(
        Executors.newScheduledThreadPool(0, Thread.ofVirtual().factory()), random, intensity, null);
  }

  public ChaosScheduler(
      RandomGenerator random, double intensity, Supplier<Boolean> recoveryChecker) {
    this(
        Executors.newScheduledThreadPool(0, Thread.ofVirtual().factory()),
        random,
        intensity,
        recoveryChecker);
  }

  public ChaosScheduler(
      ScheduledExecutorService scheduler,
      RandomGenerator random,
      double intensity,
      Supplier<Boolean> recoveryChecker) {
    this.scheduler = scheduler;
    this.random = random;
    this.recoveryChecker = recoveryChecker;
    this.setIntensity(intensity);
  }

  public void setIntensity(double intensity) {
    double boundedIntensity = Math.clamp(intensity, 0.1, 1.0);
    this.arrivalRateLambda = 0.1 + (boundedIntensity * 2.0);
    this.logNormalMu = 0.2 * boundedIntensity;
    this.logNormalSigma = 0.5 + (boundedIntensity * 1.5);
  }

  public void setRecoveryChecker(Supplier<Boolean> recoveryChecker) {
    this.recoveryChecker = recoveryChecker;
  }

  @Override
  public boolean registerChaosTask(Runnable chaosTask) {
    return registry.add(chaosTask);
  }

  @Override
  public boolean unregisterChaosTask(Runnable chaosTask) {
    return registry.remove(chaosTask);
  }

  public void start() {
    scheduleNextWave();
  }

  public ChaosBuilder chaosBuilder() {
    return new ChaosBuilder(random, this);
  }

  private void scheduleNextWave() {
    // If the system is actively verifying a recovery state baseline,
    // pause the arrival clock to let the environment settle.
    if (inRecoveryPhase) return;

    double u = random.nextDouble();
    double nextArrivalDelaySec = -Math.log(1.0 - u) / arrivalRateLambda;
    long delayMillis = Math.max(10, (long) (nextArrivalDelaySec * 1000));

    scheduler.schedule(
        () -> {
          try {
            triggerChaosWave();
          } catch (Exception e) {
            System.err.println("Error during wave execution: " + e.getMessage());
            scheduleNextWave();
          }
        },
        delayMillis,
        TimeUnit.MILLISECONDS);
  }

  private void triggerChaosWave() {
    List<Runnable> targets = new ArrayList<>();
    int countToTrigger;

    if (registry.isEmpty()) {
      // Pool is temporarily exhausted by ongoing interleaved items; backoff
      scheduleNextWave();
      return;
    }

    // Calculate target load via self-tuning adaptive EWMA bounds
    int currentCap = Math.max(1, (int) Math.round(allowedWaveSizeEwma));
    countToTrigger = currentCap;
    if (random.nextBoolean() && currentCap > 1) {
      countToTrigger -= 1;
    } else if (random.nextBoolean()) {
      countToTrigger += 1;
    }
    countToTrigger = Math.clamp(countToTrigger, 1, registry.size());

    // Optimized Random Index Extractions
    for (int i = 0; i < countToTrigger; i++) {
      int randomIndex = random.nextInt(registry.size());
      targets.add(registry.remove(randomIndex));
    }

    // INTER-WAVE INTERLEAVING: Fire off the timeline for the next wave immediately
    scheduleNextWave();

    System.out.printf(
        "\n💥 [WAVE ARRIVAL] Spawning %d faults. (Pool capacity left: %d, System Target Size: %.2f)\n",
        targets.size(), registry.size(), allowedWaveSizeEwma);

    for (Runnable event : targets) {
      System.out.println("  🔥 [START] " + event);
      scheduler.submit(event);

      if (!(event instanceof Irreversible)) {
        // Track global absolute concurrent concurrency peaks across interleaving blocks
        int currentActive = activeMutationsCount.incrementAndGet();
        globalMaxConcurrentActive.updateAndGet(currentMax -> Math.max(currentMax, currentActive));
        // Log-Normal Durations
        double z = random.nextGaussian();
        double durationSec = Math.exp(logNormalMu + (logNormalSigma * z));
        long durationMillis = (long) Math.min(60_000, durationSec * 1000);
        scheduler.schedule(
            () -> {
              try {
                System.out.println("  ✅ [STOP]  " + event);
                scheduler.submit(event).get();
              } catch (Exception e) {
                System.err.println("Fault clearing exception: " + e.getMessage());
              } finally {
                registry.add(event);

                // Clear when ALL overlapping interleaved chaos blocks settle down
                if (activeMutationsCount.decrementAndGet() == 0) {
                  inRecoveryPhase = true;
                  int peakLoadSurvived = globalMaxConcurrentActive.getAndSet(0);
                  initiateRecoveryPhase(peakLoadSurvived);
                }
              }
            },
            durationMillis,
            TimeUnit.MILLISECONDS);
      }
    }
  }

  private void initiateRecoveryPhase(int peakLoadSurvived) {
    if (recoveryChecker != null) {
      System.out.println("\n🛡️ [RECOVERY] Monitoring validation telemetry...");
      pollActiveRecoveryState(peakLoadSurvived, 1);
    } else {
      System.out.println("\n🛡️ [RECOVERY] Waiting for 3-second passive quiet window...");
      executePassiveCooldownDefault(peakLoadSurvived);
    }
  }

  private void executePassiveCooldownDefault(final int peakLoadSurvived) {
    scheduler.schedule(
        () -> {
          double performanceScore = peakLoadSurvived + 0.2;
          allowedWaveSizeEwma =
              (ewmaAlpha * performanceScore) + ((1.0 - ewmaAlpha) * allowedWaveSizeEwma);

          System.out.printf(
              "✅ [BASELINE RESTORED] Adjusted EWMA Capacity to: %.2f\n", allowedWaveSizeEwma);
          inRecoveryPhase = false;
          scheduleNextWave(); // Safely restart the chaos generation arrival loops
        },
        3,
        TimeUnit.SECONDS);
  }

  private void pollActiveRecoveryState(final int peakLoadSurvived, final int pollAttempt) {
    scheduler.schedule(
        () -> {
          boolean isHealthy = recoveryChecker != null ? recoveryChecker.get() : true;

          if (isHealthy) {
            double performanceScore =
                (pollAttempt == 1)
                    ? (peakLoadSurvived + 0.5)
                    : Math.max(1.0, peakLoadSurvived - (pollAttempt * 0.75));

            allowedWaveSizeEwma =
                (ewmaAlpha * performanceScore) + ((1.0 - ewmaAlpha) * allowedWaveSizeEwma);

            System.out.printf(
                "✅ [RECOVERY CONFIRMED] Adjusted EWMA Capacity to: %.2f\n", allowedWaveSizeEwma);

            inRecoveryPhase = false;
            scheduleNextWave();
          } else {
            pollActiveRecoveryState(peakLoadSurvived, pollAttempt + 1);
          }
        },
        1500,
        TimeUnit.MILLISECONDS);
  }
}
