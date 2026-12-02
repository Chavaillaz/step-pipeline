package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * The code of a pipeline recording its steps as it calls them, rather than declaring them.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
@FunctionalInterface
public interface PipelineBody<I extends @Nullable Object, O extends @Nullable Object> {

    /**
     * Processes the input.
     *
     * @param input The input of the run
     * @param run   The run, recording the steps
     * @return The value produced
     * @throws Exception If the processing fails or a step rejects the input
     */
    O process(I input, PipelineRun run) throws Exception;

}
