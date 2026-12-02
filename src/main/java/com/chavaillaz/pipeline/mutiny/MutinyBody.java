package com.chavaillaz.pipeline.mutiny;

import io.smallrye.mutiny.Uni;
import org.jspecify.annotations.Nullable;

/**
 * The code of a Mutiny pipeline recording its steps as it builds its chain, rather than declaring them.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
// The module requires Mutiny statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Mutiny itself
@SuppressWarnings("exports")
@FunctionalInterface
public interface MutinyBody<I extends @Nullable Object, O extends @Nullable Object> {

    /**
     * Builds the chain processing the input, each step of which goes through the run, such as with
     * {@code uni.plug(run.step("parse"))}.
     *
     * @param input The input of the run
     * @param run   The run, recording the steps
     * @return The chain producing the value
     * @throws Exception If building the chain fails
     */
    Uni<O> process(I input, MutinyRun run) throws Exception;

}
