package com.chavaillaz.pipeline.reactor;

import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepContext;

/**
 * A run of a Reactor pipeline with a body, recording the steps of its chain:
 * <pre>{@code
 * parser.parse(message).transform(run.step("parse"))
 *         .flatMap(order -> repository.save(order).transform(run.step("persist")))
 * }</pre>
 * A step is timed from its subscription until it completes, fails or is cancelled, each subscription recording it
 * anew, such as a retry does. A step subscribed once the run ended, such as one compensating its cancellation in
 * {@code doOnCancel}, still runs, missing from the summary.
 */
// The module requires Reactor statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Reactor itself
@SuppressWarnings("exports")
public interface ReactorRun {

    /**
     * Gives the name of the pipeline.
     *
     * @return The name of the pipeline
     */
    String pipeline();

    /**
     * Sets what identifies the run, once the body knows it.
     *
     * @param key The key, converted to text
     */
    void key(Object key);

    /**
     * Gives the operator recording a step, for {@link Mono#transform(Function)}.
     *
     * @param name The name of the step
     * @param <T>  The type of the value of the step
     * @return The operator
     */
    <T> Function<Mono<T>, Mono<T>> step(String name);

    /**
     * Gives the operator recording a rule: a step verifying the input, which keeps running after an earlier
     * rejection when the pipeline continues after one, and then completes empty rather than failing with its own.
     *
     * @param name The name of the rule
     * @param <T>  The type of the value of the rule
     * @return The operator
     */
    <T> Function<Mono<T>, Mono<T>> rule(String name);

    /**
     * Records a step whose publisher is built from its context, to record attributes or notes from its callbacks.
     *
     * @param name The name of the step
     * @param step The function building the publisher of the step, called at each subscription
     * @param <T>  The type of the value of the step
     * @return The publisher of the step
     */
    <T> Mono<T> step(String name, Function<StepContext, ? extends Mono<T>> step);

    /**
     * Records a rule whose publisher is built from its context.
     *
     * @param name The name of the rule
     * @param rule The function building the publisher of the rule, called at each subscription
     * @param <T>  The type of the value of the rule
     * @return The publisher of the rule
     */
    <T> Mono<T> rule(String name, Function<StepContext, ? extends Mono<T>> rule);

    /**
     * Records a rule verifying a condition at subscription, rejecting the input with the reason given when it does
     * not hold: with a {@link RejectedException}, or by emitting {@code false} when the pipeline continues after a
     * rejection.
     *
     * @param name      The name of the check
     * @param condition The condition the input has to meet
     * @param reason    Why the input is refused when it does not
     * @return The publisher emitting whether the condition holds
     */
    Mono<Boolean> check(String name, StepCondition<?> condition, String reason);

    /**
     * Records a step running another pipeline at each subscription, whose steps the summary of this run shows within
     * it, the nested run writing no summary of its own. A rejection of the nested run rejects the step and stops this
     * run with a {@link RejectedException}. Its failure fails the step with the exception it failed with, or rejects it
     * when the options of this run take that exception as a rejection.
     *
     * @param name     The name of the step
     * @param pipeline The pipeline to run
     * @param input    The input of the nested run
     * @param <T>      The type of the input
     * @param <R>      The type of the value the nested run produces
     * @return The publisher of the step, emitting the value the nested run produced
     */
    <T, R> Mono<R> pipeline(String name, ReactorPipeline<T, R> pipeline, T input);

    /**
     * Records a step the body chose not to run.
     *
     * @param name The name of the step
     */
    void skip(String name);

    /**
     * Records a value on the step whose function is running on this thread, or on the run otherwise.
     *
     * @param key   The name of the value
     * @param value The value
     * @return This run
     * @see StepContext#attribute(String, Object)
     */
    ReactorRun attribute(String key, @Nullable Object value);

    /**
     * Makes a remark on the step whose function is running on this thread, or on the run otherwise.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders
     * @return This run
     */
    ReactorRun note(String pattern, @Nullable Object... arguments);

}
