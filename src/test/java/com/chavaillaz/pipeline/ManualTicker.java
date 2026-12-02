package com.chavaillaz.pipeline;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

/**
 * A source of time moving only when a test moves it, so that the durations of a summary are known in advance.
 */
public final class ManualTicker implements LongSupplier {

    private final AtomicLong nanos = new AtomicLong();

    @Override
    public long getAsLong() {
        return nanos.get();
    }

    /**
     * Moves the time forward.
     *
     * @param duration How much time passes
     */
    public void advance(Duration duration) {
        nanos.addAndGet(duration.toNanos());
    }

    /**
     * Moves the time forward by a number of milliseconds.
     *
     * @param millis How many milliseconds pass
     */
    public void advanceMillis(double millis) {
        nanos.addAndGet(Math.round(millis * 1_000_000));
    }

}
