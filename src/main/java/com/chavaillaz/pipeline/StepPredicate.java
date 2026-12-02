package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * A condition on the value a step is given: the rule a check verifies, or what a step runs on.
 *
 * @param <T> The type of the value given
 */
@FunctionalInterface
public interface StepPredicate<T extends @Nullable Object> {

    /**
     * Evaluates the condition.
     *
     * @param value The value given
     * @return Whether the condition holds
     * @throws Exception If the condition cannot be evaluated
     */
    boolean test(T value) throws Exception;

}
