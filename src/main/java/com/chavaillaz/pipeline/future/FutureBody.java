package com.chavaillaz.pipeline.future;

import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

/**
 * The code of a pipeline whose steps return a stage, recording its steps as it chains them, rather than declaring
 * them.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
@FunctionalInterface
public interface FutureBody<I extends @Nullable Object, O extends @Nullable Object> {

    /**
     * Starts processing the input, each step of which goes through the run, such as with
     * {@code run.step("lookup", () -> customers.find(id))}.
     *
     * @param input The input of the run
     * @param run   The run, recording the steps
     * @return The stage producing the value
     * @throws Exception If starting the processing fails
     */
    CompletionStage<O> process(I input, FutureRun run) throws Exception;

}
