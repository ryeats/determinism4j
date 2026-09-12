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

import java.util.concurrent.ExecutionException;
import java.util.concurrent.RunnableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.random.RandomGenerator;

public class ChaosBuilder {

  private final RandomGenerator rand;
  private final ChaosTaskRegistry chaosTaskRegistry;

  public ChaosBuilder(RandomGenerator rand, ChaosTaskRegistry chaosTaskRegistry) {
    this.rand = rand;
    this.chaosTaskRegistry = chaosTaskRegistry;
  }

  // TODO currently just uses uniform distribution but could add a builder for other random
  // distributions
  @SafeVarargs
  public final <T> ValueGenerator<T> discrete(T... discreteValues) {
    return new ValueGenerator<>(() -> discreteValues[rand.nextInt(0, discreteValues.length)]);
  }

  public final ValueGenerator<Boolean> bool() {
    return new ValueGenerator<>(rand::nextBoolean);
  }

  public final ValueGenerator<Float> range(Float origin, Float bound) {
    return new ValueGenerator<>(() -> rand.nextFloat(origin, bound));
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

  public class ChaosTrigger<T> implements RunnableFuture<Void>, Irreversible {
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

    public ChaosTrigger<T> register() {
      chaosTaskRegistry.registerChaosTask(this);
      return this;
    }

    public boolean isTriggered() {
      return triggered.get();
    }

    public ChaosToggleableTrigger<T> getter(Supplier<T> original) {
      return new ChaosToggleableTrigger<>(trigger, setter, original);
    }

    public ChaosToggleableTrigger<T> defaultValue(T defaultValue) {
      return new ChaosToggleableTrigger<>(trigger, setter, defaultValue);
    }

    @Override
    public void run() {
      if (triggered.compareAndSet(false, true)) {
        trigger.run();
      } else {
        throw new IllegalStateException("This ChaosTask cannot be rerun multiple times.");
      }
    }

    @Override
    public boolean cancel(boolean mayInterruptIfRunning) {
      triggered.set(true);
      return chaosTaskRegistry.unregisterChaosTask(this);
    }

    @Override
    public boolean isCancelled() {
      return triggered.get();
    }

    @Override
    public boolean isDone() {
      return triggered.get();
    }

    @Override
    public Void get() throws InterruptedException, ExecutionException {
      return null;
    }

    @Override
    public Void get(long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      return null;
    }
  }

  public class ChaosToggleableTrigger<T> implements RunnableFuture<Void> {
    private final AtomicBoolean triggered = new AtomicBoolean(false);
    private final Consumer<T> setter;
    private final Supplier<T> original;
    private final Runnable trigger;
    private T value;
    private Consumer<Runnable> callback;

    public ChaosToggleableTrigger(Runnable trigger, Consumer<T> setter, Supplier<T> original) {
      this.trigger = trigger;
      this.setter = setter;
      this.original = original;
    }

    public ChaosToggleableTrigger(Runnable trigger, Consumer<T> setter, T defaultValue) {
      this.trigger = trigger;
      this.setter = setter;
      this.original = () -> defaultValue;
    }

    public <R> ChaosToggleableTrigger(
        Runnable trigger, Function<T, R> setter, Supplier<T> original) {
      this.trigger = trigger;
      this.setter = setter::apply;
      this.original = original;
    }

    public <R> ChaosToggleableTrigger(Runnable trigger, Function<T, R> setter, T defaultValue) {
      this.trigger = trigger;
      this.setter = setter::apply;
      this.original = () -> defaultValue;
    }

    public ChaosToggleableTrigger<T> register() {
      chaosTaskRegistry.registerChaosTask(this);
      return this;
    }

    public boolean isTriggered() {
      return triggered.get();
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
    public boolean cancel(boolean mayInterruptIfRunning) {
      triggered.set(true);
      return chaosTaskRegistry.unregisterChaosTask(this);
    }

    @Override
    public boolean isCancelled() {
      return triggered.get();
    }

    @Override
    public boolean isDone() {
      return triggered.get();
    }

    @Override
    public Void get() throws InterruptedException, ExecutionException {
      return null;
    }

    @Override
    public Void get(long timeout, TimeUnit unit)
        throws InterruptedException, ExecutionException, TimeoutException {
      return null;
    }
  }

  public class ValueGenerator<T> {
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
