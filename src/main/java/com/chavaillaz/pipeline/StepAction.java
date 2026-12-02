package com.chavaillaz.pipeline;

/**
 * A step of a body, producing nothing.
 *
 * @param <E> The type of the exception the step throws, a checked one passing through the run unchanged
 */
@FunctionalInterface
public interface StepAction<E extends Exception> {

    /**
     * Runs the step.
     *
     * @throws E If the step fails or rejects the input
     */
    void run() throws E;

}
