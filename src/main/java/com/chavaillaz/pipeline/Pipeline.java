package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;

import java.io.Serial;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.function.Function;
import java.util.function.UnaryOperator;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import com.chavaillaz.pipeline.internal.DeclaredStep;
import com.chavaillaz.pipeline.internal.Definition;
import com.chavaillaz.pipeline.internal.Erased;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.Handoff;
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
        boolean relayed = false;
        ObservationScope scope = journal.enter();
        try {
            value = body != null ? body.process(input, new DefaultPipelineRun(journal)) : Erased.of(execute(input, journal));
        } catch (Relayed thrown) {
            error = thrown.error();
            relayed = true;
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
        if (error instanceof InterruptedException && !relayed) {
            // Caught on its way out of the run, the interruption is kept for the code after it, the summary written
            Thread.currentThread().interrupt();
        }
        return result;
    }

    private @Nullable Object execute(@Nullable Object input, RunJournal journal) throws Exception {
        Object value = input;
        int next = 0;
        while (next < steps.size()) {
            SyncStep step = steps.get(next);
            Parallel parallel = step.parallel();
            if (parallel == null) {
                value = execute(step, value, journal);
                next++;
            } else {
                // The steps of a group follow each other, marked with the same group
                int end = next + 1;
                while (end < steps.size() && steps.get(end).parallel() == parallel) {
                    end++;
                }
                parallel.execute(steps.subList(next, end), value, journal);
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
     * A step declared by a builder, run with the other steps of its group when it has one.
     */
    private record SyncStep(String name, StepKind kind, @Nullable StepPredicate<Object> condition,
                            SyncAction action, @Nullable Parallel parallel) implements DeclaredStep<SyncStep> {

        @Override
        public SyncStep when(StepPredicate<Object> extra) {
            return new SyncStep(name, kind, Definition.and(condition, extra), action, parallel);
        }

        SyncStep in(Parallel group) {
            return new SyncStep(name, kind, condition, action, group);
        }

    }

    /**
     * The steps a call to {@link Builder#parallel(Executor, UnaryOperator)} declared, marked with the same group: two
     * calls give two groups, run one after the other, even on the same executor.
     */
    private static final class Parallel {

        private final Executor executor;

        private Parallel(Executor executor) {
            this.executor = executor;
        }

        /**
         * Runs the steps of the group at once, then ends the run as the first of them ending it would: the first
         * failure in their order, otherwise the first rejection the run does not go on after.
         *
         * @param members The steps of the group
         * @param value   The value they are given
         * @param journal The journal of the run
         * @throws Exception The exception ending the run, if any
         */
        void execute(List<SyncStep> members, @Nullable Object value, RunJournal journal) throws Exception {
            // Decided before any of them starts: the steps of a group do not see the outcomes of each other
            List<Boolean> startable = members.stream().map(member -> journal.mayStart(member.kind())).toList();
            Handoff handoff = Handoff.capture();
            List<Started> started = new ArrayList<>();
            for (int i = 0; i < members.size(); i++) {
                SyncStep member = members.get(i);
                if (!startable.get(i)) {
                    journal.notRun(member.name());
                    continue;
                }
                Started start = start(member, value, journal, handoff);
                if (start != null) {
                    started.add(start);
                }
            }
            List<@Nullable Throwable> errors = await(started);
            Throwable failure = null;
            Throwable rejection = null;
            for (int i = 0; i < started.size(); i++) {
                Throwable error = errors.get(i);
                if (error == null) {
                    continue;
                }
                // The JVM cannot go on after such an error, whatever the failures of the steps before it
                Guard.rethrowFatal(error);
                StepRecord record = started.get(i).record();
                if (record.outcome() != StepOutcome.REJECTED) {
                    failure = failure != null ? failure : error;
                } else if (!record.continuesRun()) {
                    rejection = rejection != null ? rejection : error;
                }
            }
            Throwable ending = failure != null ? failure : rejection;
            if (ending != null) {
                throw new Relayed(ending);
            }
            if (startable.contains(false)) {
                // The rejection recorded before the group ends the run after it, as it would before such a step
                throw journal.stop(null);
            }
        }

        /**
         * Starts a step of the group on the executor, unless its condition does not hold.
         *
         * @return The step started, or {@code null} when skipped
         */
        private @Nullable Started start(SyncStep member, @Nullable Object value, RunJournal journal,
                                        Handoff handoff) {
            StepPredicate<Object> condition = member.condition();
            if (condition != null) {
                boolean applies;
                try {
                    applies = condition.test(value);
                } catch (Throwable error) {
                    StepRecord record = journal.startStep(member.name(), member.kind());
                    record.end(error);
                    return new Started(record, completedFuture(error));
                }
                if (!applies) {
                    journal.skip(member.name());
                    return null;
                }
            }
            StepRecord record = journal.startStep(member.name(), member.kind());
            FutureTask<@Nullable Throwable> task = new FutureTask<>(() -> run(member, value, record, handoff));
            try {
                executor.execute(task);
            } catch (Throwable refused) {
                // Such as an executor shut down: the step fails, the others running still
                record.end(refused);
                return new Started(record, completedFuture(refused));
            }
            return new Started(record, task);
        }

        /**
         * Runs a step of the group, on a thread of the executor.
         *
         * @return The exception the step ended with, {@code null} when it succeeded
         */
        private static @Nullable Throwable run(SyncStep member, @Nullable Object value, StepRecord record,
                                               Handoff handoff) {
            ObservationScope scope = handoff.enter(record);
            try {
                member.action().apply(value, record);
                record.succeed();
                return null;
            } catch (Throwable error) {
                // A check that did not hold ended its step already: the stop it throws leaves it as it is
                record.end(error);
                if (error instanceof InterruptedException) {
                    // Kept for the executor this thread belongs to, rather than given to the thread of the run
                    Thread.currentThread().interrupt();
                }
                return error;
            } finally {
                scope.close();
            }
        }

        /**
         * Waits for the steps started to end, cancelling those still running when this thread is interrupted.
         *
         * @param started The steps started
         * @return The exception each step ended with, {@code null} for those that succeeded
         * @throws InterruptedException If this thread is interrupted while it waits
         */
        private static List<@Nullable Throwable> await(List<Started> started) throws InterruptedException {
            List<@Nullable Throwable> errors = new ArrayList<>(started.size());
            for (Started step : started) {
                try {
                    errors.add(step.ending().get());
                } catch (ExecutionException thrown) {
                    // Thrown out of the step rather than returned, such as an error of an observer the JVM cannot
                    // recover from
                    Throwable error = thrown.getCause();
                    step.record().end(error);
                    errors.add(error);
                } catch (CancellationException cancelled) {
                    // Such as by an executor cancelling the tasks it holds once shut down
                    step.record().cancel();
                    errors.add(cancelled);
                } catch (InterruptedException interrupted) {
                    for (Started running : started) {
                        running.ending().cancel(true);
                        running.record().cancel();
                    }
                    throw interrupted;
                }
            }
            return errors;
        }

    }

    /**
     * A step of a group once started: its record, and the future of the exception it ends with, {@code null} when it
     * succeeds.
     */
    private record Started(StepRecord record, Future<@Nullable Throwable> ending) {
    }

    /**
     * Carries the exception a step of a group ends the run with to the thread of the run, which does not take the
     * interruption of the thread of the step for its own.
     */
    private static final class Relayed extends RuntimeException {

        @Serial
        private static final long serialVersionUID = 1L;

        private Relayed(Throwable error) {
            super(null, error, false, false);
        }

        private Throwable error() {
            return requireNonNull(getCause());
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
            return add(declare(name, StepKind.TRANSFORM, (value, record) -> function.apply(value)));
        }

        /**
         * Adds a step running another pipeline on the value, producing the value the next steps are given. The
         * nested run writes no summary: the summary of this run shows its steps within this step. Its rejection
         * rejects this step and stops the run, and its failure fails this step.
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
         * @param executor The executor running the steps, which has to run each step it accepts, such as one
         *                 starting a virtual thread per task
         * @param group    The function declaring the steps
         * @return The builder
         */
        public Builder<I, O> parallel(Executor executor, UnaryOperator<Group<O>> group) {
            requireNonNull(executor, "executor");
            Group<O> declared = requireNonNull(requireNonNull(group, "group").apply(new Group<>(List.of(), -1)),
                    "The function declaring the group gave none");
            Parallel parallel = new Parallel(executor);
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
         * @param pipeline The pipeline to run
         * @return The group
         * @see Builder#pipeline(String, Pipeline)
         */
        public Group<T> pipeline(String name, Pipeline<? super T, ?> pipeline) {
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
         * before they start: they are reported as skipped otherwise. Called again, both conditions have to hold.
         *
         * @param condition The condition on the value they are given
         * @return The group
         * @throws IllegalStateException If no step was declared yet
         */
        public Group<T> when(StepPredicate<? super T> condition) {
            StepPredicate<Object> erased = Erased.of(requireNonNull(condition, "condition"));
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
        StepConsumer<Object> consumer = Erased.of(step);
        return (value, record) -> {
            consumer.accept(value);
            return value;
        };
    }

    private static SyncAction checking(StepPredicate<?> condition, Function<?, String> reason) {
        StepPredicate<Object> predicate = Erased.of(requireNonNull(condition, "condition"));
        Function<Object, String> because = Erased.of(requireNonNull(reason, "reason"));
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
        Function<Object, String> naming = Erased.of(requireNonNull(name, "name"));
        RuleApplier<Object, Object> applier = Erased.of(requireNonNull(rule, "rule"));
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
