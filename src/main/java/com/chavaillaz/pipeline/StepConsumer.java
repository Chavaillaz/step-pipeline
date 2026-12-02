package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * A step acting on the value it is given, which then passes on unchanged.
 *
 * @param <T> The type of the value given
 */
@FunctionalInterface
public interface StepConsumer<T extends @Nullable Object> {

    /**
     * Runs the step.
     *
     * @param value The value given
     * @throws Exception If the step fails or rejects the value
     */
    void accept(T value) throws Exception;

}
