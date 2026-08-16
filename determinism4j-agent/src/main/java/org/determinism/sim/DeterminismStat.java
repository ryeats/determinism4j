package org.determinism.sim;

public record DeterminismStat(long runtime, int lastRand, int workCount, int delayCount, int blockedCount) {
}
