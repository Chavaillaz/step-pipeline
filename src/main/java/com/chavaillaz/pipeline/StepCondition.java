package com.chavaillaz.pipeline;

/**
 * The condition a check of a body verifies.
 *
 * @param <E> The type of the exception evaluating it throws
 */
@FunctionalInterface
public interface StepCondition<E extends Exception> {

    /**
     * Evaluates the condition.
     *
     * @return Whether the condition holds
     * @throws E If the condition cannot be evaluated
     */
    boolean test() throws E;

}
