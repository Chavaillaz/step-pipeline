package com.chavaillaz.pipeline.observer;

/**
 * Makes a run or a step current on a thread until closed, on that same thread.
 */
@FunctionalInterface
public interface ObservationScope extends AutoCloseable {

    /**
     * Gives a scope doing nothing.
     *
     * @return The scope
     */
    static ObservationScope noop() {
        return () -> {
        };
    }

    /**
     * Restores what was current before the scope was opened.
     */
    @Override
    void close();

}
