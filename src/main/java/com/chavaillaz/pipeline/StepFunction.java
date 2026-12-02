package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * A step producing a value from the one it is given.
 *
 * @param <T> The type of the value given
 * @param <R> The type of the value produced
 */
@FunctionalInterface
public interface StepFunction<T extends @Nullable Object, R extends @Nullable Object> {

    /**
     * Runs the step.
     *
     * @param value The value given
     * @return The value produced
     * @throws Exception If the step fails or rejects the value
     */
    R apply(T value) throws Exception;

}
