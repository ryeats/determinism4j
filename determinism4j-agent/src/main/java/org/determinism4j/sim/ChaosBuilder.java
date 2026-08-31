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

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

public class ChaosBuilder {

  private final RandomGenerator rand;

  public ChaosBuilder(RandomGenerator rand) {
    this.rand = rand;
  }

  @SafeVarargs
  public final <T extends Number> ValueGenerator<T> discrete(T... discreteValues) {
    return new ValueGenerator<>(() -> discreteValues[rand.nextInt(0, discreteValues.length)]);
  }

  public final ValueGenerator<Double> range(Double origin, Double bound) {
    return new ValueGenerator<>(() -> rand.nextDouble(origin, bound));
  }

  public final ValueGenerator<Integer> range(Integer origin, Integer bound) {
    return new ValueGenerator<>(() -> rand.nextInt(origin, bound));
  }

  public final ValueGenerator<Long> range(Long origin, Long bound) {
    return new ValueGenerator<>(() -> rand.nextLong(origin, bound));
  }

  public ChaosTrigger<Void> trigger(Runnable trigger) {
    return new ChaosTrigger<>(trigger);
  }

  public static class ChaosTrigger<T> implements Irreversible {
    private final AtomicBoolean triggered = new AtomicBoolean(false);
    private final Runnable trigger;
    private Consumer<T> setter;

    public ChaosTrigger(Runnable trigger) {
      this.trigger = trigger;
    }

    public ChaosTrigger(Consumer<T> setter, Supplier<T> valueGenerator) {
      this.trigger = () -> setter.accept(valueGenerator.get());
      this.setter = setter;
    }

    public <R> ChaosTrigger(Function<T, R> setter, Supplier<T> valueGenerator) {
      this.trigger = () -> setter.apply(valueGenerator.get());
      this.setter = setter::apply;
    }

    public Runnable build() {
      return this;
    }

    @Override
    public void run() {
      if (triggered.compareAndSet(false, true)) {
        trigger.run();
      } else {
        throw new IllegalStateException("This chaos cannot be rerun multiple times.");
      }
    }

    @Override
    public boolean isTriggered() {
      return triggered.get();
    }

    public ChaosReversibleTrigger<T> getter(Supplier<T> original) {
      return new ChaosReversibleTrigger<>(trigger, setter, original);
    }

    public ChaosReversibleTrigger<T> defaultValue(T defaultValue) {
      return new ChaosReversibleTrigger<>(trigger, setter, defaultValue);
    }
  }

  public static class ChaosReversibleTrigger<T> implements Reversible {
    private final AtomicBoolean triggered = new AtomicBoolean(false);
    private final Consumer<T> setter;
    private final Supplier<T> original;
    private final Runnable trigger;
    private T value;

    public ChaosReversibleTrigger(Runnable trigger, Consumer<T> setter, Supplier<T> original) {
      this.trigger = trigger;
      this.setter = setter;
      this.original = original;
    }

    public ChaosReversibleTrigger(Runnable trigger, Consumer<T> setter, T defaultValue) {
      this.trigger = trigger;
      this.setter = setter;
      this.original = () -> defaultValue;
    }

    public <R> ChaosReversibleTrigger(
        Runnable trigger, Function<T, R> setter, Supplier<T> original) {
      this.trigger = trigger;
      this.setter = setter::apply;
      this.original = original;
    }

    public <R> ChaosReversibleTrigger(Runnable trigger, Function<T, R> setter, T defaultValue) {
      this.trigger = trigger;
      this.setter = setter::apply;
      this.original = () -> defaultValue;
    }

    public Runnable build() {
      return this;
    }

    @Override
    public void run() {
      if (triggered.compareAndSet(false, true)) {
        value = original.get();
        trigger.run();
      } else if (triggered.compareAndSet(true, false)) {
        setter.accept(value);
      }
    }

    @Override
    public boolean isTriggered() {
      return triggered.get();
    }
  }

  public static class ValueGenerator<T> {
    private final Supplier<T> valueGenerator;

    public ValueGenerator(Supplier<T> valueGenerator) {
      this.valueGenerator = valueGenerator;
    }

    public ChaosTrigger<T> trigger(Consumer<T> setter) {
      return new ChaosTrigger<>(setter, valueGenerator);
    }

    public <R> ChaosTrigger<T> trigger(Function<T, R> setter) {
      return new ChaosTrigger<>(setter, valueGenerator);
    }
  }
}
