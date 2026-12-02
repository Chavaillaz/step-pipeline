package com.chavaillaz.pipeline.reactor;

import reactor.core.publisher.Mono;

/**
 * The code of a Reactor pipeline recording its steps as it builds its chain, rather than declaring them.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
@FunctionalInterface
public interface ReactorBody<I, O> {

    /**
     * Builds the chain processing the input, each step of which goes through the run, such as with
     * {@code mono.transform(run.step("parse"))}.
     *
     * @param input The input of the run
     * @param run   The run, recording the steps
     * @return The chain producing the value, completing empty when it produces none
     * @throws Exception If building the chain fails
     */
    Mono<O> process(I input, ReactorRun run) throws Exception;

}
