package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * A step of a body, producing a value.
 *
 * @param <T> The type of the value produced
 * @param <E> The type of the exception the step throws, a checked one passing through the run unchanged
 */
@FunctionalInterface
public interface StepSupplier<T extends @Nullable Object, E extends Exception> {

    /**
     * Runs the step.
     *
     * @return The value produced
     * @throws E If the step fails or rejects the input
     */
    T get() throws E;

}
