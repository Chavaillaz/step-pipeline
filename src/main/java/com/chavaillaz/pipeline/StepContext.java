package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.internal.CurrentStep;

/**
 * The step running, through which it says more than whether it worked, without logging a line of its own.
 * <p>
 * What it records is only kept while the step runs, nothing being added to the step once it ended. The values given are
 * not copied: one that a later step changes is shown in the summary as that step left it.
 */
public interface StepContext {

    /**
     * Gives the step running on this thread: within a step, or the code it calls, such as a service. In an
     * asynchronous pipeline, a step runs on a thread while its function is called and its publisher subscribed or
     * requested, not in the operators or stages after it, even when its publisher emits at once. The callbacks of its
     * publisher or stage take the context the function captured:
     * <pre>{@code
     * .flatMap("lookup", order -> {
     *     StepContext step = StepContext.current();
     *     return customers.find(order.customerId()).doOnNext(customer -> step.attribute("customer", customer.id()));
     * })
     * }</pre>
     *
     * @return The step running, or a context ignoring what it is given outside of a step
     */
    static StepContext current() {
        return CurrentStep.get();
    }

    /**
     * Gives the name of the step.
     *
     * @return The name, empty outside of a step
     */
    String name();

    /**
     * Records a value, shown next to the step in the summary, written as a field of the summary event, and added to
     * the span of the step. A key recorded again keeps the latest value.
     * <p>
     * The value is turned into text when the step ends for its span, and when the run ends for the summary: pass a
     * copy or the text of one that changes meanwhile, such as a list that a later step empties.
     *
     * @param key   The name of the value, such as {@code customer}
     * @param value The value
     * @return This context
     */
    StepContext attribute(String key, @Nullable Object value);

    /**
     * Makes a remark, only shown in the summary of a run that did not succeed, and only formatted then: the
     * breadcrumbs a step would otherwise log for troubleshooting, at no cost when the run succeeds.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument, as SLF4J formats it
     * @param arguments The values replacing the placeholders, an exception given last without placeholder being
     *                  described after the message
     * @return This context
     */
    StepContext note(String pattern, @Nullable Object... arguments);

}
