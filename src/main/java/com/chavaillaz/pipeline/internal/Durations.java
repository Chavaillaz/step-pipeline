package com.chavaillaz.pipeline.internal;

import java.time.Duration;
import java.util.Locale;

/**
 * Writes durations the way a summary shows them: {@code 0.4 ms}, {@code 48 ms}, {@code 5.01 s}, {@code 2 min 5 s}.
 */
public final class Durations {

    private static final long NANOS_PER_MILLI = 1_000_000;
    private static final long NANOS_PER_SECOND = 1_000_000_000;

    private Durations() {
    }

    /**
     * Writes a duration with the precision that matters at its scale.
     *
     * @param duration The duration
     * @return The duration written
     */
    public static String format(Duration duration) {
        long nanos = Math.max(0, saturatedNanos(duration));
        if (nanos < 50_000) {
            return "<0.1 ms";
        }
        // Each scale is chosen from the value rounded to its precision, so that 9.96 ms reads 10 ms, not 10.0 ms
        long tenthsOfMilli = Math.round(nanos / 100_000.0);
        if (tenthsOfMilli < 100) {
            return String.format(Locale.ROOT, "%.1f ms", tenthsOfMilli / 10.0);
        }
        long millis = Math.round((double) nanos / NANOS_PER_MILLI);
        if (millis < 1000) {
            return millis + " ms";
        }
        long hundredthsOfSecond = Math.round(nanos / 10_000_000.0);
        if (hundredthsOfSecond < 1000) {
            return String.format(Locale.ROOT, "%.2f s", hundredthsOfSecond / 100.0);
        }
        long tenthsOfSecond = Math.round(nanos / 100_000_000.0);
        if (tenthsOfSecond < 600) {
            return String.format(Locale.ROOT, "%.1f s", tenthsOfSecond / 10.0);
        }
        long seconds = Math.round((double) nanos / NANOS_PER_SECOND);
        return (seconds / 60) + " min " + (seconds % 60) + " s";
    }

    /**
     * Gives a duration in nanoseconds, the bound of a long for one too long for it.
     *
     * @param duration The duration
     * @return The number of nanoseconds
     */
    public static long saturatedNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException tooLong) {
            return duration.isNegative() ? Long.MIN_VALUE : Long.MAX_VALUE;
        }
    }

}
