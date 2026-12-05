package com.chavaillaz.pipeline;

import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import com.chavaillaz.pipeline.internal.DeclaredStep;
import com.chavaillaz.pipeline.internal.Definition;
import com.chavaillaz.pipeline.internal.Erased;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.RunSettings;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.internal.SyncRun;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Runs the steps of a process on its input, such as the rules a message goes through, and writes one summary per
 * run, rather than a line per step:
 * <pre>{@code
 * Pipeline<OrderMessage, Order> intake = Pipeline.<OrderMessage>builder("order-intake")
 *         .key(OrderMessage::id)
 *         .map("parse", parser::parse)
 *         .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
 *         .step("persist", repository::save)
 *         .build();
 * }</pre>
 * A pipeline either declares its steps, and its summary then names the ones a stopped run never reached, or has a
 * body recording its steps as it calls them (see {@link Builder#body(PipelineBody)}). Immutable, and safe to run
 * from several threads at once.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
public final class Pipeline<I extends @Nullable Object, O extends @Nullable Object> {

    private final RunSettings<I> settings;
    private final List<SyncStep> steps;
    private final @Nullable PipelineBody<? super I, ? extends O> body;

    private Pipeline(RunSettings<I> settings, List<SyncStep> steps,
                     @Nullable PipelineBody<? super I, ? extends O> body) {
        this.settings = settings;
        this.steps = steps;
        this.body = body;
    }

    /**
     * Starts building a pipeline.
     *
     * @param name The name of the pipeline, naming its logger, summary and spans
     * @param <I>  The type of the input
     * @return The builder
     * @throws IllegalArgumentException If the name is blank
     */
    public static <I extends @Nullable Object> Builder<I, I> builder(String name) {
        return new Builder<>(Definition.of(name));
    }

    /**
     * Gives the name of the pipeline.
     *
     * @return The name
     */
    public String name() {
        return settings.name();
    }

    /**
     * Runs the pipeline, writes the summary of the run, then returns the value produced, or throws what the run
     * ended with: the exception a step threw, unchanged unless checked, which a {@link PipelineException} then
     * carries, and a {@link RejectedException} for a check that did not hold.
     *
     * @param input The input of the run
     * @return The value produced
     * @see PipelineResult#orElseThrow()
     */
    public O run(I input) {
        return evaluate(input).orElseThrow();
    }

    /**
     * Runs the pipeline, writes the summary of the run, then returns how it ended. A step failing or rejecting the
     * input throws nothing out of it: only an error the JVM cannot recover from, such as running out of memory.
     *
     * @param input The input of the run
     * @return How the run ended
     */
    public PipelineResult<O> evaluate(I input) {
        RunJournal journal = settings.start(input);
        O value = null;
        Throwable error = null;
        ObservationScope scope = journal.enter();
        try {
            value = body != null ? body.process(input, new SyncRun(journal)) : Erased.of(execute(input, journal));
        } catch (Throwable thrown) {
            error = thrown;
        } finally {
            scope.close();
        }
        if (error == null) {
            return journal.completeWith(value);
        }
        PipelineResult<O> result = journal.completeExceptionally(error);
        Guard.rethrowFatal(error);
        if (error instanceof InterruptedException) {
            // Caught on its way out of the run, the interruption is kept for the code after it, the summary written
            Thread.currentThread().interrupt();
        }
        return result;
    }

    private @Nullable Object execute(@Nullable Object input, RunJournal journal) throws Exception {
        Object value = input;
        for (SyncStep step : steps) {
            value = execute(step, value, journal);
        }
        return value;
    }

    private static @Nullable Object execute(SyncStep step, @Nullable Object value, RunJournal journal)
            throws Exception {
        if (!journal.mayStart(step.kind())) {
            // The rejection recorded ends the run here: this step and the next ones are reported as not run
            throw journal.stop(null);
        }
        StepPredicate<Object> condition = step.condition();
        if (condition != null) {
            boolean applies;
            try {
                applies = condition.test(value);
            } catch (Throwable error) {
                StepRecord record = journal.startStep(step.name(), step.kind());
                record.end(error);
                if (record.outcome() == StepOutcome.REJECTED && journal.continuesAfter(record)) {
                    return value;
                }
                throw error;
            }
            if (!applies) {
                journal.skip(step.name());
                return value;
            }
        }
        StepRecord record = journal.startStep(step.name(), step.kind());
        Object next;
        ObservationScope scope = record.enter();
        try {
            next = step.action().apply(value, record);
            record.succeed();
        } catch (Throwable error) {
            // A check that did not hold ended its step already: the stop it throws leaves it as it is
            record.end(error);
            if (record.outcome() == StepOutcome.REJECTED && journal.continuesAfter(record)) {
                return value;
            }
            throw error;
        } finally {
            scope.close();
        }
        return step.kind() == StepKind.TRANSFORM ? next : value;
    }

    /**
     * What a declared step runs, given the value of the run and the record of the step.
     */
    @FunctionalInterface
    private interface SyncAction {

        @Nullable Object apply(@Nullable Object value, StepRecord record) throws Exception;

    }

    /**
     * A step declared by a builder.
     */
    private record SyncStep(String name, StepKind kind, @Nullable StepPredicate<Object> condition,
                            SyncAction action) implements DeclaredStep<SyncStep> {

        @Override
        public SyncStep when(StepPredicate<Object> extra) {
            return new SyncStep(name, kind, Definition.and(condition, extra), action);
        }

    }

    /**
     * Builds a pipeline. Immutable: each call gives another builder, so that one kept aside is not changed by the
     * pipelines built from it.
     *
     * @param <I> The type of the input
     * @param <O> The type of the value the steps declared so far produce
     */
    public static final class Builder<I extends @Nullable Object, O extends @Nullable Object> {

        private final Definition<I, SyncStep> definition;

        private Builder(Definition<I, SyncStep> definition) {
            this.definition = definition;
        }

        /**
         * Sets the settings the pipeline shares with others, {@link PipelineOptions#defaults()} otherwise.
         *
         * @param options The settings
         * @return The builder
         */
        public Builder<I, O> options(PipelineOptions options) {
            return new Builder<>(definition.withOptions(options));
        }

        /**
         * Sets the logger of the summary, {@code com.chavaillaz.pipeline.} followed by the name of the pipeline
         * otherwise, so that each pipeline can be tuned on its own in the configuration of the logging.
         *
         * @param logger The logger
         * @return The builder
         */
        public Builder<I, O> logger(Logger logger) {
            return new Builder<>(definition.withLogger(logger));
        }

        /**
         * Sets what the pipeline does once a step rejects its input, {@link RejectionPolicy#STOP} otherwise.
         *
         * @param policy The policy
         * @return The builder
         */
        public Builder<I, O> onRejection(RejectionPolicy policy) {
            return new Builder<>(definition.withPolicy(policy));
        }

        /**
         * Sets what identifies a run, shown in its summary and its span, such as the identifier of a message. A
         * function failing leaves the run without key, and fails nothing.
         *
         * @param key The function reading the key from the input, converted to text
         * @return The builder
         */
        public Builder<I, O> key(Function<? super I, ? extends @Nullable Object> key) {
            return new Builder<>(definition.withKey(key));
        }

        /**
         * Adds a step producing the value the next steps are given.
         *
         * @param name The name of the step
         * @param step The function producing the value
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, R> map(String name, StepFunction<? super O, ? extends R> step) {
            StepFunction<Object, Object> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> function.apply(value));
        }

        /**
         * Adds a step acting on the value, which passes on unchanged, such as persisting it.
         *
         * @param name The name of the step
         * @param step The action
         * @return The builder
         */
        public Builder<I, O> step(String name, StepConsumer<? super O> step) {
            StepConsumer<Object> consumer = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.ACTION, (value, record) -> {
                consumer.accept(value);
                return value;
            });
        }

        /**
         * Adds a rule: a step verifying the value, which throws a {@link RejectedException}, or another exception
         * {@link PipelineOptions#isRejection(Throwable) rejecting} it, to refuse it.
         *
         * @param name The name of the rule
         * @param rule The verification
         * @return The builder
         * @see RejectionPolicy
         */
        public Builder<I, O> rule(String name, StepConsumer<? super O> rule) {
            StepConsumer<Object> consumer = Erased.of(requireNonNull(rule, "rule"));
            return add(name, StepKind.RULE, (value, record) -> {
                consumer.accept(value);
                return value;
            });
        }

        /**
         * Adds a rule verifying a condition, rejecting the value with the reason given when it does not hold.
         *
         * @param name      The name of the check
         * @param condition The condition the value has to meet
         * @param reason    Why the value is refused when it does not
         * @return The builder
         */
        public Builder<I, O> check(String name, StepPredicate<? super O> condition, String reason) {
            requireNonNull(reason, "reason");
            return check(name, condition, value -> reason);
        }

        /**
         * Adds a rule verifying a condition, rejecting the value with the reason computed from it when it does not
         * hold.
         *
         * @param name      The name of the check
         * @param condition The condition the value has to meet
         * @param reason    The function giving why the value is refused when it does not
         * @return The builder
         */
        public Builder<I, O> check(String name, StepPredicate<? super O> condition,
                                   Function<? super O, String> reason) {
            StepPredicate<Object> predicate = Erased.of(requireNonNull(condition, "condition"));
            Function<Object, String> because = Erased.of(requireNonNull(reason, "reason"));
            return add(name, StepKind.RULE, (value, record) -> {
                if (!predicate.test(value)) {
                    record.reject(because.apply(value));
                    if (!record.continuesRun()) {
                        throw record.stopRun();
                    }
                }
                return value;
            });
        }

        /**
         * Adds a rule for each element of a list, such as the rules of an application, in its order.
         *
         * @param rules The rules
         * @param name  The function naming the step of a rule
         * @param rule  The function applying a rule to the value
         * @param <R>   The type of the rules
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, O> rules(Iterable<? extends R> rules,
                                                               Function<? super R, String> name,
                                                               RuleApplier<? super R, ? super O> rule) {
            requireNonNull(rules, "rules");
            requireNonNull(name, "name");
            RuleApplier<Object, Object> applier = Erased.of(requireNonNull(rule, "rule"));
            List<SyncStep> added = new ArrayList<>();
            for (R element : rules) {
                String stepName = RunSettings.requireName(name.apply(element), "step");
                added.add(new SyncStep(stepName, StepKind.RULE, null, (value, record) -> {
                    applier.apply(element, value);
                    return value;
                }));
            }
            return new Builder<>(definition.withSteps(added));
        }

        /**
         * Runs the steps the previous call declared only when a condition holds: they are reported as skipped
         * otherwise. Called again, both conditions have to hold.
         *
         * @param condition The condition on the value they are given
         * @return The builder
         * @throws IllegalStateException If no step was declared yet, or the previous call declared one producing the
         *                               value of the next steps, which has to run for that value to exist
         */
        public Builder<I, O> when(StepPredicate<? super O> condition) {
            return new Builder<>(definition.when(Erased.of(requireNonNull(condition, "condition"))));
        }

        /**
         * Builds the pipeline running the steps declared.
         *
         * @return The pipeline
         */
        public Pipeline<I, O> build() {
            return new Pipeline<>(definition.settings(true), definition.steps(), null);
        }

        /**
         * Builds a pipeline whose body records its steps as it calls them, for code that keeps its own flow, local
         * variables passing between steps as they do without the library:
         * <pre>{@code
         * Pipeline<OrderMessage, Order> intake = Pipeline.<OrderMessage>builder("order-intake")
         *         .body((message, run) -> {
         *             Order order = run.step("parse", () -> parser.parse(message));
         *             Customer customer = run.step("lookup", () -> customers.find(order.customerId()));
         *             run.step("persist", () -> repository.save(order.with(customer)));
         *             return order;
         *         });
         * }</pre>
         * Its summary only lists the steps the body called.
         *
         * @param body The body
         * @param <R>  The type of the value produced
         * @return The pipeline
         * @throws IllegalStateException If steps were declared
         */
        public <R extends @Nullable Object> Pipeline<I, R> body(PipelineBody<? super I, ? extends R> body) {
            requireNonNull(body, "body");
            if (definition.hasSteps()) {
                throw new IllegalStateException("A pipeline either declares its steps or has a body recording them");
            }
            return new Pipeline<>(definition.settings(false), List.of(), body);
        }

        private <R extends @Nullable Object> Builder<I, R> add(String name, StepKind kind, SyncAction action) {
            SyncStep step = new SyncStep(RunSettings.requireName(name, "step"), kind, null, action);
            return new Builder<>(definition.withSteps(List.of(step)));
        }

    }

}
