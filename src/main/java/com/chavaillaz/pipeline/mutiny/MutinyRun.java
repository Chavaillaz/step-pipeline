package com.chavaillaz.pipeline.mutiny;

import java.util.function.Function;

import io.smallrye.mutiny.Uni;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepContext;

/**
 * A run of a Mutiny pipeline with a body, recording the steps of its chain:
 * <pre>{@code
 * parser.parse(message).plug(run.step("parse"))
 *         .chain(order -> repository.save(order).plug(run.step("persist")))
 * }</pre>
 * A step is timed from its subscription until it emits, fails or is cancelled, each subscription recording it anew,
 * such as a retry does. A step subscribed once the run ended, such as one compensating its cancellation in
 * {@code onCancellation()}, still runs, missing from the summary.
 */
// The module requires Mutiny statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Mutiny itself
@SuppressWarnings("exports")
public interface MutinyRun {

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
     * Gives the operator recording a step, for {@link Uni#plug(Function)}.
     *
     * @param name The name of the step
     * @param <T>  The type of the item of the step
     * @return The operator
     */
    <T extends @Nullable Object> Function<Uni<T>, Uni<T>> step(String name);

    /**
     * Gives the operator recording a rule: a step verifying the input, which keeps running after an earlier
     * rejection when the pipeline continues after one, and then emits {@code null} rather than failing with its own.
     *
     * @param name The name of the rule
     * @param <T>  The type of the item of the rule
     * @return The operator
     */
    <T extends @Nullable Object> Function<Uni<T>, Uni<T>> rule(String name);

    /**
     * Records a step whose publisher is built from its context, to record attributes or notes from its callbacks.
     *
     * @param name The name of the step
     * @param step The function building the publisher of the step, called at each subscription
     * @param <T>  The type of the item of the step
     * @return The publisher of the step
     */
    <T extends @Nullable Object> Uni<T> step(String name, Function<StepContext, Uni<T>> step);

    /**
     * Records a rule whose publisher is built from its context.
     *
     * @param name The name of the rule
     * @param rule The function building the publisher of the rule, called at each subscription
     * @param <T>  The type of the item of the rule
     * @return The publisher of the rule
     */
    <T extends @Nullable Object> Uni<T> rule(String name, Function<StepContext, Uni<T>> rule);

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
    Uni<Boolean> check(String name, StepCondition<?> condition, String reason);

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
    <T extends @Nullable Object, R extends @Nullable Object> Uni<R> pipeline(String name, MutinyPipeline<T, R> pipeline,
                                                                            T input);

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
    MutinyRun attribute(String key, @Nullable Object value);

    /**
     * Makes a remark on the step whose function is running on this thread, or on the run otherwise.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders
     * @return This run
     */
    MutinyRun note(String pattern, @Nullable Object... arguments);

}
