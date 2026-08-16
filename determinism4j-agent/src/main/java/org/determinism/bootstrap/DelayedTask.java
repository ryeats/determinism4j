package org.determinism.bootstrap;

import java.util.concurrent.Delayed;
import java.util.concurrent.FutureTask;
import java.util.concurrent.RunnableScheduledFuture;
import java.util.concurrent.TimeUnit;

import static java.util.concurrent.TimeUnit.NANOSECONDS;

public class DelayedTask
        extends FutureTask<Void> implements RunnableScheduledFuture<Void> {

  /** The nanoTime-based time when the task is enabled to execute. */
  private final long time;

  /**
   * Creates a one-shot action with given nanoTime-based trigger time.
   */
  DelayedTask(Runnable r, long triggerTime) {
    super(r, null);
    this.time = triggerTime;
  }

  public long getDelay(TimeUnit unit) {
    return unit.convert(time - SimulationTime.onNanoTime(), NANOSECONDS);
  }


  public int compareTo(Delayed other) {
    if (other == this) // compare zero if same object
      return 0;
    if (other instanceof DelayedTask) {
      DelayedTask x = (DelayedTask)other;
      long diff = time - x.time;
      if (diff < 0)
        return -1;
      else if (diff > 0)
        return 1;
      else
        return 1;
    }
    long diff = getDelay(NANOSECONDS) - other.getDelay(NANOSECONDS);
    return (diff < 0) ? -1 : (diff > 0) ? 1 : 0;
  }

  public boolean isPeriodic() {
    return false;
  }

  public boolean cancel(boolean mayInterruptIfRunning) {
    return false;
  }

  public void run() {
      super.run();
  }

}
