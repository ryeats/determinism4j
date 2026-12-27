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
package org.determinism4j.agent;

import org.determinism4j.sim.AgentSimulation;

public final class MainTemplates {

  // 1. static void main(String[] args)
  public static class StaticWithArgs {
    private static void $originalMain(String[] args) throws Throwable {
      throw new AssertionError("Template placeholder");
    }

    public static void main(String[] args) throws Throwable {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  $originalMain(args);
                } catch (Throwable t) {
                  $sneakyThrow(t);
                }
              })
          .join();
      AgentSimulation.setCompletionChecker(() -> true);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void $sneakyThrow(Throwable e) throws E {
      throw (E) e;
    }
  }

  // 2. static void main()
  public static class StaticNoArgs {
    private static void $originalMain() throws Throwable {
      throw new AssertionError("Template placeholder");
    }

    public static void main() throws Throwable {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  $originalMain();
                } catch (Throwable t) {
                  $sneakyThrow(t);
                }
              })
          .join();
      AgentSimulation.setCompletionChecker(() -> true);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void $sneakyThrow(Throwable e) throws E {
      throw (E) e;
    }
  }

  // 3. void main(String[] args) (instance main)
  public static class InstanceWithArgs {
    private void $originalMain(String[] args) throws Throwable {
      throw new AssertionError("Template placeholder");
    }

    public void main(String[] args) throws Throwable {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  $originalMain(args);
                } catch (Throwable t) {
                  $sneakyThrow(t);
                }
              })
          .join();
      AgentSimulation.setCompletionChecker(() -> true);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void $sneakyThrow(Throwable e) throws E {
      throw (E) e;
    }
  }

  // 4. void main() (instance no-arg main)
  public static class InstanceNoArgs {
    private void $originalMain() throws Throwable {
      throw new AssertionError("Template placeholder");
    }

    public void main() throws Throwable {
      Thread.ofVirtual()
          .start(
              () -> {
                try {
                  $originalMain();
                } catch (Throwable t) {
                  $sneakyThrow(t);
                }
              })
          .join();
      AgentSimulation.setCompletionChecker(() -> true);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void $sneakyThrow(Throwable e) throws E {
      throw (E) e;
    }
  }
}
