package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import com.chavaillaz.pipeline.internal.DeclaredStep;
import com.chavaillaz.pipeline.internal.Definition;
import com.chavaillaz.pipeline.internal.Erased;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.Results;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.RunSettings;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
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
     * carries, and a {@link RejectedException} describing the run for a check that did not hold, or for a
     * {@link RejectedException} a step threw, which it then carries as its cause.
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
        return evaluate(input, settings.start(input));
    }

    /**
     * Runs the pipeline within a step of another run, which reports the run in place of its summary.
     *
     * @param step  The step running the pipeline
     * @param input The input of the run
     * @return How the run ended
     */
    PipelineResult<O> evaluateWithin(StepRecord step, I input) {
        return evaluate(input, settings.startWithin(step, input));
    }

    private PipelineResult<O> evaluate(I input, RunJournal journal) {
        O value = null;
        Throwable error = null;
        ObservationScope scope = journal.enter();
        try {
            value = body != null ? body.process(input, new DefaultPipelineRun(journal)) : Erased.of(execute(input, journal));
        } catch (ParallelGroup.Relayed thrown) {
            error = thrown.error();
        } catch (DefaultPipelineRun.NestedFailure thrown) {
            error = requireNonNull(thrown.getCause());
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
        if (error instanceof InterruptedException && !journal.nested() && !journal.relayed(error)) {
            // Restores the interruption caught on its way out of the run, once the summary is written, for the code
            // after it. A nested run leaves it to the step running it, and one a group carried from another thread is
            // not an interruption of this thread
            Thread.currentThread().interrupt();
        }
        return result;
    }

    private @Nullable Object execute(@Nullable Object input, RunJournal journal) throws Exception {
        Object value = input;
        int next = 0;
        while (next < steps.size()) {
            SyncStep step = steps.get(next);
            if (journal.ended()) {
                // Cancelled with the step it is nested in, such as at its deadline: the steps left do not start
                throw journal.endedBefore(step.name());
            }
            ParallelGroup group = step.group();
            if (group == null) {
                value = execute(step, value, journal);
                next++;
            } else {
                // The steps of a group follow each other, marked with the same group
                int end = next + 1;
                while (end < steps.size() && steps.get(end).group() == group) {
                    end++;
                }
                group.execute(steps.subList(next, end), value, journal);
                next = end;
            }
        }
        return value;
    }

    private static @Nullable Object execute(SyncStep step, @Nullable Object value, RunJournal journal)
            throws Exception {
        if (!journal.mayStart(step.kind())) {
            // The rejection recorded ends the run here: this step and the next ones are reported as not run
            throw journal.stop(null);
        }
        StepPredicate<@Nullable Object> condition = step.condition();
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
            if (journal.ended()) {
                // Cancelled while the condition ran, such as with the step the run is nested in
                throw journal.endedBefore(step.name());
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
    interface SyncAction {

        @Nullable Object apply(@Nullable Object value, StepRecord record) throws Exception;

    }

    /**
     * A step declared by a builder, run with the other steps of its group when it has one.
     */
    record SyncStep(String name, StepKind kind, @Nullable StepPredicate<@Nullable Object> condition, SyncAction action,
                    @Nullable ParallelGroup group) implements DeclaredStep<SyncStep> {

        @Override
        public SyncStep when(StepPredicate<@Nullable Object> extra) {
            return new SyncStep(name, kind, Definition.and(condition, extra), action, group);
        }

        SyncStep in(ParallelGroup parallel) {
            return new SyncStep(name, kind, condition, action, parallel);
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
            StepFunction<@Nullable Object, @Nullable Object> function = Erased.of(requireNonNull(step, "step"));
            return add(declare(name, StepKind.TRANSFORM, (value, record) -> function.apply(value)));
        }

        /**
         * Adds a step running another pipeline on the value, producing the value the next steps are given. The
         * nested run writes no summary: the summary of this run shows its steps within this step. Its rejection
         * rejects this step and stops the run. Its failure fails this step, or rejects it when the options of this run
         * {@link PipelineOptions#isRejection(Throwable) take its exception as a rejection}.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run
         * @param <R>      The type of the value it produces
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, R> pipeline(String name,
                                                                   Pipeline<? super O, ? extends R> pipeline) {
            return add(declare(name, StepKind.TRANSFORM, nesting(pipeline)));
        }

        /**
         * Adds a step acting on the value, which passes on unchanged, such as persisting it.
         *
         * @param name The name of the step
         * @param step The action
         * @return The builder
         */
        public Builder<I, O> step(String name, StepConsumer<? super O> step) {
            return add(declare(name, StepKind.ACTION, consuming(requireNonNull(step, "step"))));
        }

        /**
         * Adds a step running another pipeline on the value, which passes on unchanged, so that
         * {@link #when(StepPredicate)} can skip it. The nested run is reported and ends the step as with
         * {@link #pipeline(String, Pipeline)}.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run, whose value is dropped
         * @return The builder
         */
        public Builder<I, O> step(String name, Pipeline<? super O, ?> pipeline) {
            return add(declare(name, StepKind.ACTION, nesting(pipeline)));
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
            return add(declare(name, StepKind.RULE, consuming(requireNonNull(rule, "rule"))));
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
            return add(declare(name, StepKind.RULE, checking(condition, reason)));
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
            return new Builder<>(definition.withSteps(ruleSteps(rules, name, rule)));
        }

        /**
         * Adds steps running at once on an executor, such as calls to services not depending on each other:
         * <pre>{@code
         * .parallel(executor, group -> group
         *         .step("reserve", inventory::reserve)
         *         .check("fraud", fraud::accepts, "suspected fraud")
         *         .step("notify", mailer::confirm))
         * }</pre>
         * They are all given the value, which passes on unchanged once they all ended, and see on their thread the
         * step context, observation and MDC they would see on the thread of the run. A step failing or rejecting the
         * value lets the others end: the run then fails with the first failure in their order, or else stops as the
         * {@link RejectionPolicy} has it. Interrupted while it waits for them, the thread of the run cancels those
         * still running. A {@link #when(StepPredicate)} following this call conditions all of them.
         *
         * @param executor The executor running the steps, which has to run each step it accepts, even while its
         *                 threads wait for a nested group, such as one starting a virtual thread per task
         * @param group    The function declaring the steps
         * @return The builder
         */
        public Builder<I, O> parallel(Executor executor, UnaryOperator<Group<O>> group) {
            return parallel(new ParallelGroup(requireNonNull(executor, "executor"), null), group);
        }

        /**
         * Adds steps running at once on an executor within a deadline, as {@link #parallel(Executor, UnaryOperator)}
         * does otherwise. The steps still running when it passes fail with a
         * {@link java.util.concurrent.TimeoutException} and are interrupted, the run not waiting for them to stop.
         * Those still waiting for a thread fail the same way and never start, and a pipeline nested in a late step
         * starts no other step.
         *
         * @param executor The executor running the steps, which has to run each step it accepts, even while its
         *                 threads wait for a nested group, such as one starting a virtual thread per task
         * @param timeout  How long the steps may take, once their conditions are tested
         * @param group    The function declaring the steps
         * @return The builder
         * @throws IllegalArgumentException If the timeout is not positive
         */
        public Builder<I, O> parallel(Executor executor, Duration timeout, UnaryOperator<Group<O>> group) {
            requireNonNull(executor, "executor");
            requireNonNull(timeout, "timeout");
            if (timeout.isNegative() || timeout.isZero()) {
                throw new IllegalArgumentException("The timeout of a group must be positive: " + timeout);
            }
            return parallel(new ParallelGroup(executor, timeout), group);
        }

        private Builder<I, O> parallel(ParallelGroup parallel, UnaryOperator<Group<O>> group) {
            Group<O> declared = requireNonNull(requireNonNull(group, "group").apply(new Group<>(List.of(), -1)),
                    "The function declaring the group gave none");
            List<SyncStep> members = declared.steps.stream().map(step -> step.in(parallel)).toList();
            return new Builder<>(definition.withSteps(members));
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

        private <R extends @Nullable Object> Builder<I, R> add(SyncStep step) {
            return new Builder<>(definition.withSteps(List.of(step)));
        }

    }

    /**
     * Declares the steps of a group, run at once, each given the same value: they must not depend on each other, and
     * the value has to be safe to read from several threads. Immutable: each call gives another group.
     *
     * @param <T> The type of the value
     * @see Builder#parallel(Executor, UnaryOperator)
     */
    public static final class Group<T extends @Nullable Object> {

        private final List<SyncStep> steps;
        private final int lastCall;

        private Group(List<SyncStep> steps, int lastCall) {
            this.steps = List.copyOf(steps);
            this.lastCall = lastCall;
        }

        /**
         * Adds a step acting on the value, such as calling a service.
         *
         * @param name The name of the step
         * @param step The action
         * @return The group
         */
        public Group<T> step(String name, StepConsumer<? super T> step) {
            return with(List.of(declare(name, StepKind.ACTION, consuming(requireNonNull(step, "step")))));
        }

        /**
         * Adds a step running another pipeline on the value, whose steps the summary of the run shows within it.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run, whose value is dropped
         * @return The group
         * @see Builder#step(String, Pipeline)
         */
        public Group<T> step(String name, Pipeline<? super T, ?> pipeline) {
            return with(List.of(declare(name, StepKind.ACTION, nesting(pipeline))));
        }

        /**
         * Adds a rule: a step verifying the value, which throws a {@link RejectedException}, or another exception
         * {@link PipelineOptions#isRejection(Throwable) rejecting} it, to refuse it.
         *
         * @param name The name of the rule
         * @param rule The verification
         * @return The group
         */
        public Group<T> rule(String name, StepConsumer<? super T> rule) {
            return with(List.of(declare(name, StepKind.RULE, consuming(requireNonNull(rule, "rule")))));
        }

        /**
         * Adds a rule verifying a condition, rejecting the value with the reason given when it does not hold.
         *
         * @param name      The name of the check
         * @param condition The condition the value has to meet
         * @param reason    Why the value is refused when it does not
         * @return The group
         */
        public Group<T> check(String name, StepPredicate<? super T> condition, String reason) {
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
         * @return The group
         */
        public Group<T> check(String name, StepPredicate<? super T> condition, Function<? super T, String> reason) {
            return with(List.of(declare(name, StepKind.RULE, checking(condition, reason))));
        }

        /**
         * Adds a rule for each element of a list, such as the rules of an application.
         *
         * @param rules The rules
         * @param name  The function naming the step of a rule
         * @param rule  The function applying a rule to the value
         * @param <R>   The type of the rules
         * @return The group
         */
        public <R extends @Nullable Object> Group<T> rules(Iterable<? extends R> rules,
                                                           Function<? super R, String> name,
                                                           RuleApplier<? super R, ? super T> rule) {
            return with(ruleSteps(rules, name, rule));
        }

        /**
         * Runs the steps the previous call declared only when a condition holds, verified on the thread of the run
         * before any step of the group starts: they are reported as skipped otherwise. Called again, both conditions
         * have to hold.
         *
         * @param condition The condition on the value they are given
         * @return The group
         * @throws IllegalStateException If no step was declared yet
         */
        public Group<T> when(StepPredicate<? super T> condition) {
            StepPredicate<@Nullable Object> erased = Erased.of(requireNonNull(condition, "condition"));
            return new Group<>(Definition.conditioned(steps, lastCall, erased), lastCall);
        }

        private Group<T> with(List<SyncStep> added) {
            List<SyncStep> all = new ArrayList<>(steps);
            all.addAll(added);
            return new Group<>(all, steps.size());
        }

    }

    private static SyncStep declare(String name, StepKind kind, SyncAction action) {
        return new SyncStep(requireName(name, "step"), kind, null, action, null);
    }

    private static SyncAction nesting(Pipeline<?, ?> pipeline) {
        Pipeline<@Nullable Object, @Nullable Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
        return (value, record) -> switch (nested.evaluateWithin(record, value)) {
            case PipelineResult.Succeeded<@Nullable Object> succeeded -> succeeded.value();
            case PipelineResult.Rejected<@Nullable Object> rejected -> throw record.rejectedBy(rejected);
            // The exception itself, as a step throwing it: this run reports and throws it as its own
            case PipelineResult.Failed<@Nullable Object> failed -> throw failed.error() instanceof Exception exception
                    ? exception
                    : Results.unchecked(failed);
        };
    }

    private static SyncAction consuming(StepConsumer<?> step) {
        StepConsumer<@Nullable Object> consumer = Erased.of(step);
        return (value, record) -> {
            consumer.accept(value);
            return value;
        };
    }

    private static SyncAction checking(StepPredicate<?> condition, Function<?, String> reason) {
        StepPredicate<@Nullable Object> predicate = Erased.of(requireNonNull(condition, "condition"));
        Function<@Nullable Object, String> because = Erased.of(requireNonNull(reason, "reason"));
        return (value, record) -> {
            if (!predicate.test(value)) {
                record.reject(because.apply(value));
                if (!record.continuesRun()) {
                    throw record.stopRun();
                }
            }
            return value;
        };
    }

    private static List<SyncStep> ruleSteps(Iterable<?> rules, Function<?, String> name, RuleApplier<?, ?> rule) {
        requireNonNull(rules, "rules");
        Function<@Nullable Object, String> naming = Erased.of(requireNonNull(name, "name"));
        RuleApplier<@Nullable Object, @Nullable Object> applier = Erased.of(requireNonNull(rule, "rule"));
        List<SyncStep> added = new ArrayList<>();
        for (@Nullable Object element : rules) {
            added.add(declare(naming.apply(element), StepKind.RULE, (value, record) -> {
                applier.apply(element, value);
                return value;
            }));
        }
        return added;
    }

}
