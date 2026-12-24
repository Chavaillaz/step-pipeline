package com.chavaillaz.pipeline.internal;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The step running on each thread.
 */
public final class CurrentStep {

    private static final ThreadLocal<@Nullable StepRecord> CURRENT = new ThreadLocal<>();

    private CurrentStep() {
    }

    /**
     * Gives the step running on this thread.
     *
     * @return The step, or a context ignoring what it is given outside of a step
     */
    public static StepContext get() {
        StepRecord record = CURRENT.get();
        return record != null ? record : NoopStep.INSTANCE;
    }

    /**
     * Gives the step running on this thread.
     *
     * @return The step, or {@code null} outside of a step
     */
    static @Nullable StepRecord record() {
        return CURRENT.get();
    }

    /**
     * Makes a step the one running on this thread.
     *
     * @param record The step, or {@code null} for none
     * @return The scope restoring the step running before
     */
    static ObservationScope enter(@Nullable StepRecord record) {
        StepRecord previous = CURRENT.get();
        set(record);
        return () -> set(previous);
    }

    private static void set(@Nullable StepRecord record) {
        if (record == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(record);
        }
    }

    /**
     * The context outside of a step, ignoring what it is given.
     */
    private static final class NoopStep implements StepContext {

        private static final NoopStep INSTANCE = new NoopStep();

        @Override
        public String name() {
            return "";
        }

        @Override
        public StepContext attribute(String key, @Nullable Object value) {
            return this;
        }

        @Override
        public StepContext note(String pattern, @Nullable Object... arguments) {
            return this;
        }

    }

}
