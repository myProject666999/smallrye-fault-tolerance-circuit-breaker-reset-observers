package io.smallrye.faulttolerance.core.util;

/**
 * Minimal source of the current time, in nanoseconds. Exists to allow
 * tests to use a fake time source instead of the system clock.
 */
@FunctionalInterface
public interface TimeSource {
    long nanoTime();

    static TimeSource system() {
        return System::nanoTime;
    }
}
