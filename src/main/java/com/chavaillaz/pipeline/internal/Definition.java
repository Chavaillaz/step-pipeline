package com.chavaillaz.pipeline.internal;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.StepPredicate;

/**
 * What a builder declared so far. Immutable: each change gives another definition, so that a builder kept aside is
 * not changed by the one built from it.
 *
 * @param name     The name of the pipeline
 * @param options  The settings of the pipeline
 * @param logger   The logger of its summary, if set
 * @param policy   What it does once a step rejects its input
 * @param key      What identifies a run, read from its input, if set
 * @param steps    The steps declared, in order
 * @param lastCall The position of the first step the last call declared, negative when none can be conditioned
 * @param <I>      The type of the input
 * @param <S>      The type of the steps
 */
public record Definition<I extends @Nullable Object, S extends DeclaredStep<S>>(
        String name,
        PipelineOptions options,
        @Nullable Logger logger,
        RejectionPolicy policy,
        @Nullable Function<? super I, ? extends @Nullable Object> key,
        List<S> steps,
        int lastCall) {

    /**
     * Creates a definition, keeping a copy of its steps.
     */
    public Definition {
        steps = List.copyOf(steps);
    }

    /**
     * Starts the definition of a pipeline.
     *
     * @param name The name of the pipeline
     * @param <I>  The type of the input
     * @param <S>  The type of the steps
     * @return The definition, without steps
     * @throws IllegalArgumentException If the name is blank
     */
    public static <I extends @Nullable Object, S extends DeclaredStep<S>> Definition<I, S> of(String name) {
        return new Definition<>(requireName(name, "pipeline"), PipelineOptions.defaults(), null,
                RejectionPolicy.STOP, null, List.<S>of(), -1);
    }

    /**
     * Sets the settings of the pipeline.
     *
     * @param options The settings
     * @return The changed definition
     */
    public Definition<I, S> withOptions(PipelineOptions options) {
        return new Definition<>(name, requireNonNull(options, "options"), logger, policy, key, steps, lastCall);
    }

    /**
     * Sets the logger of the summary.
     *
     * @param logger The logger
     * @return The changed definition
     */
    public Definition<I, S> withLogger(Logger logger) {
        return new Definition<>(name, options, requireNonNull(logger, "logger"), policy, key, steps, lastCall);
    }

    /**
     * Sets what the pipeline does once a step rejects its input.
     *
     * @param policy The policy
     * @return The changed definition
     */
    public Definition<I, S> withPolicy(RejectionPolicy policy) {
        return new Definition<>(name, options, logger, requireNonNull(policy, "policy"), key, steps, lastCall);
    }

    /**
     * Sets what identifies a run.
     *
     * @param key The function reading it from the input
     * @return The changed definition
     */
    public Definition<I, S> withKey(Function<? super I, ? extends @Nullable Object> key) {
        return new Definition<>(name, options, logger, policy, requireNonNull(key, "key"), steps, lastCall);
    }

    /**
     * Adds steps after those declared.
     *
     * @param added The steps
     * @return The changed definition
     */
    public Definition<I, S> withSteps(List<S> added) {
        List<S> all = new ArrayList<>(steps);
        all.addAll(added);
        // A list of rules may be empty, such as when an application has none: a condition on it has none to skip
        return new Definition<>(name, options, logger, policy, key, all, steps.size());
    }

    /**
     * Puts the steps the last call declared under a condition.
     *
     * @param condition The condition on the value they are given
     * @return The changed definition
     * @throws IllegalStateException If no step was declared, or the last one produces the value of the next ones,
     *                               which has to run for the value to exist
     */
    public Definition<I, S> when(StepPredicate<@Nullable Object> condition) {
        return new Definition<>(name, options, logger, policy, key, conditioned(steps, lastCall, condition), lastCall);
    }

    /**
     * Puts the steps the last call declared under a condition.
     *
     * @param steps     The steps declared
     * @param lastCall  The position of the first step the last call declared, negative when none can be conditioned
     * @param condition The condition on the value they are given
     * @param <S>       The type of the steps
     * @return The steps, those of the last call under the condition
     * @throws IllegalStateException If no step was declared, or the last call declared one producing the value of
     *                               the next ones, which has to run for the value to exist
     */
    public static <S extends DeclaredStep<S>> List<S> conditioned(List<S> steps, int lastCall,
                                                                  StepPredicate<@Nullable Object> condition) {
        requireNonNull(condition, "condition");
        if (lastCall < 0) {
            throw new IllegalStateException(
                    "when(...) conditions the steps declared just before it, and there are none");
        }
        List<S> all = new ArrayList<>(steps);
        for (int i = lastCall; i < all.size(); i++) {
            S step = all.get(i);
            if (step.kind() == StepKind.TRANSFORM) {
                throw new IllegalStateException("The step " + step.name() + " produces the value of the next steps, "
                        + "so it cannot be skipped: only a step keeping the value can be conditioned, such as one "
                        + "declared through step(...), which runs a nested pipeline as well");
            }
            all.set(i, step.when(condition));
        }
        return all;
    }

    /**
     * Tells whether the pipeline declares steps.
     *
     * @return {@code true} once a step is declared
     */
    public boolean hasSteps() {
        return !steps.isEmpty();
    }

    /**
     * Gives what the runs of the pipeline start with.
     *
     * @param withPlan Whether the declared steps are reported when the run does not reach them
     * @return The settings of the runs
     */
    public RunSettings<I> settings(boolean withPlan) {
        List<String> plan = withPlan ? steps.stream().map(DeclaredStep::name).toList() : List.of();
        return new RunSettings<>(name, options, logger != null ? logger : RunSettings.defaultLogger(name), policy,
                key, plan);
    }

    /**
     * Combines two conditions.
     *
     * @param first  The condition a step already had, if any
     * @param second The condition added
     * @return The condition holding when both do
     */
    public static StepPredicate<@Nullable Object> and(@Nullable StepPredicate<@Nullable Object> first,
                                                      StepPredicate<@Nullable Object> second) {
        return first == null ? second : value -> first.test(value) && second.test(value);
    }

}
