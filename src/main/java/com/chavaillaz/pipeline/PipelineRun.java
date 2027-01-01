package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * A run of a pipeline with a body, recording the steps the body calls through it:
 * <pre>{@code
 * Order order = run.step("parse", () -> parser.parse(message));
 * run.check("credit", () -> customer.credit().covers(order.amount()), "credit limit exceeded");
 * run.step("persist", () -> repository.save(order));
 * }</pre>
 * A step returns what its code returns, and throws what its code throws, once recorded. The exception type of a
 * step is the one of its code, so that a step throwing no checked exception needs no handling. Its code is not
 * called once the run ended, such as cancelled with the step it is nested in: the step throws a
 * {@link java.util.concurrent.CancellationException} then. Steps may be called from several threads at once, such as
 * by the tasks of an executor the body waits for.
 */
public interface PipelineRun {

    /**
     * Gives the name of the pipeline.
     *
     * @return The name of the pipeline
     */
    String pipeline();

    /**
     * Sets what identifies the run, once the body knows it, such as an identifier read from the input.
     *
     * @param key The key, converted to text
     */
    void key(Object key);

    /**
     * Runs a step producing a value.
     *
     * @param name The name of the step
     * @param step The code of the step
     * @param <T>  The type of the value
     * @param <E>  The type of the exception the step throws
     * @return The value the step produced
     * @throws E                 If the step throws it
     * @throws RejectedException If an earlier rule rejected the input and the pipeline continues after a
     *                           rejection: this step is reported as not run
     */
    <T extends @Nullable Object, E extends Exception> T step(String name, StepSupplier<T, E> step) throws E;

    /**
     * Runs a step producing nothing.
     *
     * @param name The name of the step
     * @param step The code of the step
     * @param <E>  The type of the exception the step throws
     * @throws E                 If the step throws it
     * @throws RejectedException If an earlier rule rejected the input and the pipeline continues after a
     *                           rejection: this step is reported as not run
     */
    <E extends Exception> void step(String name, StepAction<E> step) throws E;

    /**
     * Runs a rule: a step verifying the input, which keeps running after an earlier rejection when the pipeline
     * continues after one, and then records its own rejection rather than throwing it.
     *
     * @param name The name of the rule
     * @param rule The code verifying the input, throwing a {@link RejectedException} to refuse it
     * @param <E>  The type of the exception the rule throws
     * @throws E If the rule fails, or rejects the input when the pipeline stops at the first rejection
     */
    <E extends Exception> void rule(String name, StepAction<E> rule) throws E;

    /**
     * Runs a rule verifying a condition, rejecting the input with the reason given when it does not hold.
     *
     * @param name      The name of the check
     * @param condition The condition the input has to meet
     * @param reason    Why the input is refused when it does not
     * @param <E>       The type of the exception evaluating the condition throws
     * @return Whether the condition holds, {@code false} only when the pipeline continues after a rejection
     * @throws E                 If the condition cannot be evaluated
     * @throws RejectedException If the condition does not hold and the pipeline stops at the first rejection
     */
    <E extends Exception> boolean check(String name, StepCondition<E> condition, String reason) throws E;

    /**
     * Runs another pipeline as a step, whose steps the summary of this run shows within it, the nested run writing
     * no summary of its own. Its failure fails the step, or rejects it when the options of this run take its exception
     * as a rejection. The exception is thrown as {@link Pipeline#run(Object)} throws it: a checked one in a
     * {@link PipelineException}. Unless the body handles it, this run ends with the exception itself.
     *
     * @param name     The name of the step
     * @param pipeline The pipeline to run
     * @param input    The input of the nested run
     * @param <T>      The type of the input
     * @param <R>      The type of the value the nested run produces
     * @return The value the nested run produced
     * @throws RejectedException If the nested run rejected its input, which rejects the step and stops this run, or
     *                           if an earlier rule rejected the input and the pipeline continues after a rejection:
     *                           this step is reported as not run
     */
    <T extends @Nullable Object, R extends @Nullable Object> R pipeline(String name, Pipeline<T, R> pipeline, T input);

    /**
     * Records a step the body chose not to run.
     *
     * @param name The name of the step
     */
    void skip(String name);

    /**
     * Records a value on the step running on this thread, or on the run outside of a step.
     *
     * @param key   The name of the value
     * @param value The value
     * @return This run
     * @see StepContext#attribute(String, Object)
     */
    PipelineRun attribute(String key, @Nullable Object value);

    /**
     * Makes a remark on the step running on this thread, or on the run outside of a step.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders
     * @return This run
     * @see StepContext#note(String, Object...)
     */
    PipelineRun note(String pattern, @Nullable Object... arguments);

}
