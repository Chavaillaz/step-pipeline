package com.chavaillaz.pipeline.future;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepSupplier;

/**
 * A run of a pipeline with a body, recording the steps whose stages it chains:
 * <pre>{@code
 * run.step("lookup", () -> customers.find(message.customerId()))
 *         .thenCompose(customer -> run.step("price", () -> pricing.price(message, customer)))
 * }</pre>
 * A step is timed from the call of its code, which starts its stage, until the stage completes. Its code is not
 * called once the run ended, such as cancelled by its caller: the future of the step is cancelled then. Completed by
 * the body, such as cancelled or timed out, the future of a step cancels the step, along with the run nested in it.
 */
public interface FutureRun {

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
     * Starts a step, calling its code at once. After an earlier rejection, when the pipeline continues after one,
     * the step is reported as not run instead, and its future fails with a {@link RejectedException}.
     *
     * @param name The name of the step
     * @param step The code starting the stage of the step
     * @param <T>  The type of the value of the step
     * @return The future of the step, completing as its stage did once the step is recorded
     */
    <T extends @Nullable Object> CompletableFuture<T> step(String name,
                                                           StepSupplier<? extends CompletionStage<T>, ?> step);

    /**
     * Starts a rule: a step verifying the input, which keeps running after an earlier rejection when the pipeline
     * continues after one, and then completes with {@code null} rather than failing with its own. By default, its
     * rejection only stops what is chained to its future, such as
     * {@code run.rule(...).thenCompose(known -> run.step("persist", ...))}: a step started beside it still runs.
     *
     * @param name The name of the rule
     * @param rule The code starting the stage verifying the input, failing with a {@link RejectedException} to
     *             refuse it
     * @param <T>  The type of the value of the rule
     * @return The future of the rule
     */
    <T extends @Nullable Object> CompletableFuture<T> rule(String name,
                                                           StepSupplier<? extends CompletionStage<T>, ?> rule);

    /**
     * Runs a rule verifying a condition at once, rejecting the input with the reason given when it does not hold:
     * with a {@link RejectedException}, or by completing with {@code false} when the pipeline continues after a
     * rejection. By default, its rejection only stops what is chained to its future, such as
     * {@code run.check(...).thenCompose(holds -> run.step("persist", ...))}: a step started beside it still runs.
     *
     * @param name      The name of the check
     * @param condition The condition the input has to meet
     * @param reason    Why the input is refused when it does not
     * @return The future completing with whether the condition holds
     */
    CompletableFuture<Boolean> check(String name, StepCondition<?> condition, String reason);

    /**
     * Starts a step running another pipeline at once, whose steps the summary of this run shows within it, the nested
     * run writing no summary of its own. A rejection of the nested run rejects the step and stops this run with a
     * {@link RejectedException}. Its failure fails the step with the exception it failed with, or rejects it when the
     * options of this run take that exception as a rejection.
     *
     * @param name     The name of the step
     * @param pipeline The pipeline to run
     * @param input    The input of the nested run
     * @param <T>      The type of the input
     * @param <R>      The type of the value the nested run produces
     * @return The future of the step, completing with the value the nested run produced
     */
    <T extends @Nullable Object, R extends @Nullable Object> CompletableFuture<R> pipeline(
            String name, FuturePipeline<T, R> pipeline, T input);

    /**
     * Records a step the body chose not to run.
     *
     * @param name The name of the step
     */
    void skip(String name);

    /**
     * Records a value on the step whose code is called on this thread, or on the run otherwise.
     *
     * @param key   The name of the value
     * @param value The value
     * @return This run
     * @see StepContext#attribute(String, Object)
     */
    FutureRun attribute(String key, @Nullable Object value);

    /**
     * Makes a remark on the step whose code is called on this thread, or on the run otherwise.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders
     * @return This run
     */
    FutureRun note(String pattern, @Nullable Object... arguments);

}
