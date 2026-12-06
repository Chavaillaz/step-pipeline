package com.chavaillaz.pipeline;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.LongSupplier;

import com.chavaillaz.pipeline.summary.SummaryWriter;

/**
 * A source of time moving only when a test moves it, so that the durations of a summary are known in advance.
 * <p>
 * A step takes its end after its function returns: a thread that function releases can move the time first, unless
 * released by an observer of the end of the step instead.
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
     * Gives the options writing the summaries to a writer, timed by this ticker.
     *
     * @param writer The writer of the summaries
     * @return The options
     */
    public PipelineOptions options(SummaryWriter writer) {
        return PipelineOptions.builder()
                .summaryWriter(writer)
                .ticker(this)
                .build();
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
