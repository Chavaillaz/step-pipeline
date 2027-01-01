package com.chavaillaz.pipeline.mutiny;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;

import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.RuleFunction;
import com.chavaillaz.pipeline.StepFunction;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepPredicate;
import com.chavaillaz.pipeline.internal.DeclaredStep;
import com.chavaillaz.pipeline.internal.Definition;
import com.chavaillaz.pipeline.internal.Erased;
import com.chavaillaz.pipeline.internal.Results;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.RunSettings;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * A pipeline whose steps return a {@link Uni}, run at each subscription:
 * <pre>{@code
 * MutinyPipeline<OrderMessage, Order> intake = MutinyPipeline.<OrderMessage>builder("order-intake")
 *         .key(OrderMessage::id)
 *         .map("parse", parser::parse)
 *         .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
 *         .flatMap("enrich", enricher::enrich)
 *         .step("persist", repository::persist)
 *         .build();
 * }</pre>
 * Each subscription is a run, whose summary is written once it emits, fails or is cancelled. Immutable, and safe to
 * run from several threads at once.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
// The module requires Mutiny statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Mutiny itself
@SuppressWarnings("exports")
public final class MutinyPipeline<I extends @Nullable Object, O extends @Nullable Object> {

    private final RunSettings<I> settings;
    private final List<MutinyStep> steps;
    private final @Nullable MutinyBody<? super I, O> body;

    private MutinyPipeline(RunSettings<I> settings, List<MutinyStep> steps, @Nullable MutinyBody<? super I, O> body) {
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
     * Gives the run of the pipeline on an input, emitting the value produced, or failing as the run ended: with the
     * exception a step failed or was rejected with, unchanged, and a {@link RejectedException} describing the run for
     * a check that did not hold, or for a {@link RejectedException} a step threw, which it then carries as its cause.
     * The summary is written before.
     *
     * @param input The input of the run
     * @return The run
     */
    public Uni<O> run(I input) {
        return evaluate(input).onItem().transformToUni(result -> result instanceof PipelineResult.Succeeded<O> succeeded
                ? Uni.createFrom().item(succeeded.value())
                : Uni.createFrom().failure(Results.signal(result)));
    }

    /**
     * Gives the run of the pipeline on an input, emitting how it ended, and never failing for a step: a stream of
     * messages, for instance, goes on after one is rejected. The summary is written before.
     *
     * @param input The input of the run
     * @return The run
     */
    public Uni<PipelineResult<O>> evaluate(I input) {
        return evaluate(input, () -> settings.start(input));
    }

    /**
     * Gives the run of the pipeline within a step of another run, which reports the run in place of its summary. It
     * emits the value produced, or fails as the step ends: rejected by the run, which stops the other, or with the
     * exception the run failed with.
     *
     * @param step  The step running the pipeline
     * @param input The input of the run
     * @return The run
     */
    Uni<O> runWithin(StepRecord step, I input) {
        Uni<PipelineResult<O>> run = evaluate(input, () -> settings.startWithin(step, input));
        return run.onItem().transformToUni(result -> switch (result) {
            case PipelineResult.Succeeded<O> succeeded -> Uni.createFrom().item(succeeded.value());
            case PipelineResult.Rejected<O> rejected -> Uni.createFrom().failure(step.rejectedBy(rejected));
            case PipelineResult.Failed<O> failed -> Uni.createFrom().failure(failed.error());
        });
    }

    private Uni<PipelineResult<O>> evaluate(I input, Supplier<RunJournal> start) {
        return Uni.createFrom().deferred(() -> {
            RunJournal journal = start.get();
            Uni<O> execution;
            ObservationScope scope = journal.enter();
            try {
                execution = body != null
                        ? requireNonNull(body.process(input, new DefaultMutinyRun(journal)), "The body gave no publisher")
                        : Erased.of(execute(input, journal));
            } catch (Throwable error) {
                // Mutiny makes every exception a failure, even one the JVM cannot recover from, and so does the run
                execution = Uni.createFrom().failure(error);
            } finally {
                scope.close();
            }
            return execution
                    .onItemOrFailure().transform((value, failure) -> failure == null
                            ? journal.completeWith(value)
                            : journal.<O>completeExceptionally(failure))
                    .onCancellation().invoke(journal::cancel);
        });
    }

    private Uni<@Nullable Object> execute(@Nullable Object input, RunJournal journal) {
        // One operator runs the steps in turn: an operator per step would nest their events in the stack, as deep as
        // the steps are many when they complete at once. A step may give the next ones null, which a Multi cannot carry
        AtomicReference<@Nullable Object> value = new AtomicReference<>(input);
        return Multi.createFrom().iterable(steps)
                .onItem().transformToUniAndConcatenate(step -> execute(step, value.get(), journal)
                        .onItem().invoke(value::set))
                .onItem().ignoreAsUni()
                .onItem().transform(ignored -> value.get());
    }

    private static Uni<@Nullable Object> execute(MutinyStep step, @Nullable Object value, RunJournal journal) {
        return Uni.createFrom().deferred(() -> {
            if (journal.ended()) {
                // Cancelled as the step before ended: the steps left do not start, nor are their conditions tested
                return Uni.createFrom().failure(journal.endedBefore(step.name()));
            }
            StepPredicate<@Nullable Object> condition = step.condition();
            if (condition != null && journal.mayStart(step.kind())) {
                boolean applies;
                try {
                    applies = journal.test(condition, value);
                } catch (Throwable error) {
                    StepRecord record = journal.startStep(step.name(), step.kind());
                    record.end(error);
                    return record.outcome() == StepOutcome.REJECTED && record.continuesRun()
                            ? Uni.createFrom().item(value)
                            : Uni.createFrom().failure(error);
                }
                if (!applies) {
                    journal.skip(step.name());
                    return Uni.createFrom().item(value);
                }
            }
            Uni<@Nullable Object> recorded = MutinySteps.recordDeclared(journal, step.name(), step.kind(),
                    record -> step.action().apply(value, record));
            return step.kind() == StepKind.TRANSFORM ? recorded : recorded.replaceWith(value);
        });
    }

    /**
     * What a declared step runs, given the value of the run and the record of the step.
     */
    @FunctionalInterface
    private interface MutinyAction {

        Uni<@Nullable Object> apply(@Nullable Object value, StepRecord record) throws Exception;

    }

    /**
     * A step declared by a builder.
     */
    private record MutinyStep(String name, StepKind kind, @Nullable StepPredicate<@Nullable Object> condition,
                              MutinyAction action) implements DeclaredStep<MutinyStep> {

        @Override
        public MutinyStep when(StepPredicate<@Nullable Object> extra) {
            return new MutinyStep(name, kind, Definition.and(condition, extra), action);
        }

    }

    /**
     * Builds a Mutiny pipeline. Immutable: each call gives another builder.
     *
     * @param <I> The type of the input
     * @param <O> The type of the value the steps declared so far produce
     */
    public static final class Builder<I extends @Nullable Object, O extends @Nullable Object> {

        private final Definition<I, MutinyStep> definition;

        private Builder(Definition<I, MutinyStep> definition) {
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
         * otherwise.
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
         * Sets what identifies a run, shown in its summary and its span.
         *
         * @param key The function reading the key from the input, converted to text
         * @return The builder
         */
        public Builder<I, O> key(Function<? super I, ? extends @Nullable Object> key) {
            return new Builder<>(definition.withKey(key));
        }

        /**
         * Adds a synchronous step producing the value the next steps are given.
         *
         * @param name The name of the step
         * @param step The function producing the value
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, R> map(String name, StepFunction<? super O, ? extends R> step) {
            StepFunction<@Nullable Object, @Nullable Object> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> Uni.createFrom().item(function.apply(value)));
        }

        /**
         * Adds a step whose publisher produces the value the next steps are given.
         *
         * @param name The name of the step
         * @param step The function giving the publisher
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, R> flatMap(String name,
                                                                  StepFunction<? super O, ? extends Uni<? extends R>> step) {
            StepFunction<@Nullable Object, Uni<@Nullable Object>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> required(name, function.apply(value)));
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
                                                                   MutinyPipeline<? super O, ? extends R> pipeline) {
            MutinyPipeline<@Nullable Object, @Nullable Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
            return add(name, StepKind.TRANSFORM, (value, record) -> nested.runWithin(record, value));
        }

        /**
         * Adds a step acting on the value through a publisher, whose item is awaited, the value passing on
         * unchanged.
         *
         * @param name The name of the step
         * @param step The function giving the publisher, such as saving the value
         * @return The builder
         */
        public Builder<I, O> step(String name, StepFunction<? super O, ? extends Uni<?>> step) {
            StepFunction<@Nullable Object, Uni<?>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.ACTION, (value, record) -> awaited(name, function.apply(value), value));
        }

        /**
         * Adds a step running another pipeline on the value, which passes on unchanged, so that
         * {@link #when(StepPredicate)} can skip it. The nested run is reported and ends the step as with
         * {@link #pipeline(String, MutinyPipeline)}.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run, whose value is dropped
         * @return The builder
         */
        public Builder<I, O> step(String name, MutinyPipeline<? super O, ?> pipeline) {
            MutinyPipeline<@Nullable Object, @Nullable Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
            return add(name, StepKind.ACTION, (value, record) -> nested.runWithin(record, value));
        }

        /**
         * Adds a rule: a step verifying the value through a publisher, which fails with a {@link RejectedException},
         * or another exception {@link PipelineOptions#isRejection(Throwable) rejecting} it, to refuse it.
         *
         * @param name The name of the rule
         * @param rule The function giving the publisher verifying the value
         * @return The builder
         */
        public Builder<I, O> rule(String name, StepFunction<? super O, ? extends Uni<?>> rule) {
            StepFunction<@Nullable Object, Uni<?>> function = Erased.of(requireNonNull(rule, "rule"));
            return add(name, StepKind.RULE, (value, record) -> awaited(name, function.apply(value), value));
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
            StepPredicate<@Nullable Object> predicate = Erased.of(requireNonNull(condition, "condition"));
            Function<@Nullable Object, String> because = Erased.of(requireNonNull(reason, "reason"));
            return add(name, StepKind.RULE, (value, record) -> {
                if (predicate.test(value)) {
                    return Uni.createFrom().item(value);
                }
                record.reject(because.apply(value));
                return record.continuesRun()
                        ? Uni.createFrom().item(value)
                        : Uni.createFrom().failure(record.stopRun());
            });
        }

        /**
         * Adds a rule for each element of a list, in its order.
         *
         * @param rules The rules
         * @param name  The function naming the step of a rule
         * @param rule  The function giving the publisher applying a rule to the value
         * @param <R>   The type of the rules
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, O> rules(Iterable<? extends R> rules,
                                                               Function<? super R, String> name,
                                                               RuleFunction<? super R, ? super O, ? extends Uni<?>> rule) {
            requireNonNull(rules, "rules");
            requireNonNull(name, "name");
            RuleFunction<@Nullable Object, @Nullable Object, Uni<?>> function = Erased.of(requireNonNull(rule, "rule"));
            List<MutinyStep> added = new ArrayList<>();
            for (R element : rules) {
                String stepName = requireName(name.apply(element), "step");
                added.add(new MutinyStep(stepName, StepKind.RULE, null,
                        (value, record) -> awaited(stepName, function.apply(element, value), value)));
            }
            return new Builder<>(definition.withSteps(added));
        }

        /**
         * Runs the steps the previous call declared only when a condition holds: they are reported as skipped
         * otherwise.
         *
         * @param condition The condition on the value they are given
         * @return The builder
         * @throws IllegalStateException If no step was declared yet, or the previous call declared one producing the
         *                               value of the next steps
         */
        public Builder<I, O> when(StepPredicate<? super O> condition) {
            return new Builder<>(definition.when(Erased.of(requireNonNull(condition, "condition"))));
        }

        /**
         * Builds the pipeline running the steps declared.
         *
         * @return The pipeline
         */
        public MutinyPipeline<I, O> build() {
            return new MutinyPipeline<>(definition.settings(true), definition.steps(), null);
        }

        /**
         * Builds a pipeline whose body records the steps of the chain it builds:
         * <pre>{@code
         * MutinyPipeline<OrderMessage, Order> intake = MutinyPipeline.<OrderMessage>builder("order-intake")
         *         .body((message, run) -> parser.parse(message).plug(run.step("parse"))
         *                 .chain(order -> repository.persist(order).plug(run.step("persist"))));
         * }</pre>
         * Its summary only lists the steps the chain went through.
         *
         * @param body The body
         * @param <R>  The type of the value produced
         * @return The pipeline
         * @throws IllegalStateException If steps were declared
         */
        public <R extends @Nullable Object> MutinyPipeline<I, R> body(MutinyBody<? super I, R> body) {
            requireNonNull(body, "body");
            if (definition.hasSteps()) {
                throw new IllegalStateException("A pipeline either declares its steps or has a body recording them");
            }
            return new MutinyPipeline<>(definition.settings(false), List.of(), body);
        }

        private <R extends @Nullable Object> Builder<I, R> add(String name, StepKind kind, MutinyAction action) {
            MutinyStep step = new MutinyStep(requireName(name, "step"), kind, null, action);
            return new Builder<>(definition.withSteps(List.of(step)));
        }

        private static Uni<@Nullable Object> required(String name, @Nullable Uni<@Nullable Object> uni) {
            return requireNonNull(uni, () -> "The step " + name + " gave no publisher");
        }

        private static Uni<@Nullable Object> awaited(String name, @Nullable Uni<?> uni, @Nullable Object value) {
            return requireNonNull(uni, () -> "The step " + name + " gave no publisher").replaceWith(value);
        }

    }

}
