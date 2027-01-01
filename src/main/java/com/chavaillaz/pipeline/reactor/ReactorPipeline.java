package com.chavaillaz.pipeline.reactor;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.util.ArrayList;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Publisher;
import org.slf4j.Logger;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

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
 * A pipeline whose steps return a {@link Mono}, run at each subscription:
 * <pre>{@code
 * ReactorPipeline<OrderMessage, Order> intake = ReactorPipeline.<OrderMessage>builder("order-intake")
 *         .key(OrderMessage::id)
 *         .map("parse", parser::parse)
 *         .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
 *         .flatMap("enrich", enricher::enrich)
 *         .step("persist", repository::save)
 *         .build();
 * }</pre>
 * Each subscription is a run, whose summary is written once it completes, fails or is cancelled. The run and the
 * observations of its steps travel in the context of the subscription, never in a thread-local variable from one
 * thread to the next. Immutable, and safe to run from several threads at once.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
// The module requires Reactor statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Reactor itself
@SuppressWarnings("exports")
public final class ReactorPipeline<I, O> {

    private final RunSettings<I> settings;
    private final List<ReactorStep> steps;
    private final @Nullable ReactorBody<? super I, O> body;

    private ReactorPipeline(RunSettings<I> settings, List<ReactorStep> steps, @Nullable ReactorBody<? super I, O> body) {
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
    public static <I> Builder<I, I> builder(String name) {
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
     * @return The run, completing empty when a body produced no value
     */
    public Mono<O> run(I input) {
        return evaluate(input).flatMap(result -> result instanceof PipelineResult.Succeeded<O> succeeded
                ? Mono.justOrEmpty(succeeded.value())
                : Mono.error(Results.signal(result)));
    }

    /**
     * Gives the run of the pipeline on an input, emitting how it ended, and never failing for a step: a stream of
     * messages, for instance, goes on after one is rejected. The summary is written before. A body completing empty,
     * as a {@code Mono<Void>} does, succeeds with a {@code null} value. An error the JVM cannot recover from, such as
     * running out of memory, is thrown rather than signalled, as Reactor does, once the summary is written.
     *
     * @param input The input of the run
     * @return The run
     */
    public Mono<PipelineResult<O>> evaluate(I input) {
        return evaluate(input, () -> settings.start(input));
    }

    /**
     * Gives the run of the pipeline within a step of another run, which reports the run in place of its summary. It
     * emits the value produced, or fails as the step ends: rejected by the run, which stops the other, or with the
     * exception the run failed with.
     *
     * @param step  The step running the pipeline
     * @param input The input of the run
     * @return The run, completing empty when a body produced no value
     */
    Mono<O> runWithin(StepRecord step, I input) {
        return evaluate(input, () -> settings.startWithin(step, input)).flatMap(result -> switch (result) {
            case PipelineResult.Succeeded<O> succeeded -> Mono.justOrEmpty(succeeded.value());
            case PipelineResult.Rejected<O> rejected -> Mono.error(step.rejectedBy(rejected));
            case PipelineResult.Failed<O> failed -> Mono.error(failed.error());
        });
    }

    private Mono<PipelineResult<O>> evaluate(I input, Supplier<RunJournal> start) {
        return Mono.defer(() -> {
            RunJournal journal = start.get();
            Mono<O> execution;
            ObservationScope scope = journal.enter();
            try {
                execution = body != null
                        ? requireNonNull(body.process(input, new DefaultReactorRun(journal)), "The body gave no publisher")
                        : Erased.of(execute(input, journal));
            } catch (Throwable error) {
                ReactorSteps.throwIfFatal(journal, null, error);
                execution = Mono.error(Exceptions.unwrap(error));
            } finally {
                scope.close();
            }
            return execution
                    .map(journal::completeWith)
                    .switchIfEmpty(Mono.fromSupplier(() -> journal.<O>completeWith(null)))
                    .onErrorResume(error -> Mono.just(journal.completeExceptionally(error)))
                    .doOnCancel(journal::cancel);
        });
    }

    private Mono<Object> execute(I input, RunJournal journal) {
        // One operator runs the steps in turn: an operator per step would nest their signals in the stack, as deep as
        // the steps are many when they complete at once. Counting them without prefetch holds none of them, which a
        // failure would give to the discard hook of the subscriber
        AtomicReference<Object> value = new AtomicReference<>(
                requireNonNull(input, "The input of the run is null, which Reactor does not carry"));
        return Flux.range(0, steps.size())
                .concatMap(index -> execute(steps.get(index), value.get(), journal).doOnNext(value::set), 0)
                .then(Mono.fromSupplier(value::get));
    }

    private static Mono<Object> execute(ReactorStep step, Object value, RunJournal journal) {
        return Mono.defer(() -> {
            if (journal.ended()) {
                // Cancelled as the step before ended: the steps left do not start, nor are their conditions tested
                return Mono.error(journal.endedBefore(step.name()));
            }
            StepPredicate<@Nullable Object> condition = step.condition();
            if (condition != null && journal.mayStart(step.kind())) {
                boolean applies;
                try {
                    applies = journal.test(condition, value);
                } catch (Throwable error) {
                    StepRecord record = journal.startStep(step.name(), step.kind());
                    ReactorSteps.throwIfFatal(journal, record, error);
                    Throwable unwrapped = Exceptions.unwrap(error);
                    record.end(unwrapped);
                    return record.outcome() == StepOutcome.REJECTED && record.continuesRun()
                            ? Mono.just(value)
                            : Mono.error(unwrapped);
                }
                if (!applies) {
                    journal.skip(step.name());
                    return Mono.just(value);
                }
            }
            Mono<Object> recorded = ReactorSteps.recordDeclared(journal, step.name(), step.kind(),
                    record -> step.action().apply(value, record));
            return step.kind() == StepKind.TRANSFORM ? recorded : recorded.thenReturn(value);
        });
    }

    /**
     * What a declared step runs, given the value of the run and the record of the step.
     */
    @FunctionalInterface
    private interface ReactorAction {

        Mono<Object> apply(Object value, StepRecord record) throws Exception;

    }

    /**
     * A step declared by a builder.
     */
    private record ReactorStep(String name, StepKind kind, @Nullable StepPredicate<@Nullable Object> condition,
                               ReactorAction action) implements DeclaredStep<ReactorStep> {

        @Override
        public ReactorStep when(StepPredicate<@Nullable Object> extra) {
            return new ReactorStep(name, kind, Definition.and(condition, extra), action);
        }

    }

    /**
     * Builds a Reactor pipeline. Immutable: each call gives another builder.
     *
     * @param <I> The type of the input
     * @param <O> The type of the value the steps declared so far produce
     */
    public static final class Builder<I, O> {

        private final Definition<I, ReactorStep> definition;

        private Builder(Definition<I, ReactorStep> definition) {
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
         * @param step The function producing the value, which must not be {@code null}
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R> Builder<I, R> map(String name, StepFunction<? super O, ? extends R> step) {
            StepFunction<Object, @Nullable Object> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> Mono.just(produced(name, function.apply(value))));
        }

        /**
         * Adds a step whose publisher produces the value the next steps are given. Completing empty fails the step,
         * the next ones having no value to be given.
         *
         * @param name The name of the step
         * @param step The function giving the publisher
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R> Builder<I, R> flatMap(String name, StepFunction<? super O, ? extends Mono<? extends R>> step) {
            StepFunction<Object, Mono<Object>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> required(name, function.apply(value)));
        }

        /**
         * Adds a step running another pipeline on the value, producing the value the next steps are given. The
         * nested run writes no summary: the summary of this run shows its steps within this step. Its rejection
         * rejects this step and stops the run. Its failure fails this step, or rejects it when the options of this run
         * {@link PipelineOptions#isRejection(Throwable) take its exception as a rejection}. A nested body completing
         * empty fails this step.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run
         * @param <R>      The type of the value it produces
         * @return The builder
         */
        public <R> Builder<I, R> pipeline(String name, ReactorPipeline<? super O, ? extends R> pipeline) {
            ReactorPipeline<Object, Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
            return add(name, StepKind.TRANSFORM, (value, record) -> required(name, nested.runWithin(record, value)));
        }

        /**
         * Adds a step acting on the value through a publisher, whose completion is awaited, the value passing on
         * unchanged.
         *
         * @param name The name of the step
         * @param step The function giving the publisher, such as saving the value
         * @return The builder
         */
        public Builder<I, O> step(String name, StepFunction<? super O, ? extends Publisher<?>> step) {
            StepFunction<Object, Publisher<?>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.ACTION, (value, record) -> awaited(name, function.apply(value), value));
        }

        /**
         * Adds a step running another pipeline on the value, which passes on unchanged, so that
         * {@link #when(StepPredicate)} can skip it. The nested run is reported and ends the step as with
         * {@link #pipeline(String, ReactorPipeline)}, except that its body may complete empty.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run, whose value is dropped
         * @return The builder
         */
        public Builder<I, O> step(String name, ReactorPipeline<? super O, ?> pipeline) {
            ReactorPipeline<Object, Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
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
        public Builder<I, O> rule(String name, StepFunction<? super O, ? extends Publisher<?>> rule) {
            StepFunction<Object, Publisher<?>> function = Erased.of(requireNonNull(rule, "rule"));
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
            StepPredicate<Object> predicate = Erased.of(requireNonNull(condition, "condition"));
            Function<Object, String> because = Erased.of(requireNonNull(reason, "reason"));
            return add(name, StepKind.RULE, (value, record) -> {
                if (predicate.test(value)) {
                    return Mono.just(value);
                }
                record.reject(because.apply(value));
                return record.continuesRun() ? Mono.just(value) : Mono.error(record.stopRun());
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
        public <R> Builder<I, O> rules(Iterable<? extends R> rules, Function<? super R, String> name,
                                       RuleFunction<? super R, ? super O, ? extends Publisher<?>> rule) {
            requireNonNull(rules, "rules");
            requireNonNull(name, "name");
            RuleFunction<Object, Object, Publisher<?>> function = Erased.of(requireNonNull(rule, "rule"));
            List<ReactorStep> added = new ArrayList<>();
            for (R element : rules) {
                String stepName = requireName(name.apply(element), "step");
                added.add(new ReactorStep(stepName, StepKind.RULE, null,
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
        public ReactorPipeline<I, O> build() {
            return new ReactorPipeline<>(definition.settings(true), definition.steps(), null);
        }

        /**
         * Builds a pipeline whose body records the steps of the chain it builds:
         * <pre>{@code
         * ReactorPipeline<OrderMessage, Order> intake = ReactorPipeline.<OrderMessage>builder("order-intake")
         *         .body((message, run) -> parser.parse(message).transform(run.step("parse"))
         *                 .flatMap(order -> repository.save(order).transform(run.step("persist"))));
         * }</pre>
         * Its summary only lists the steps the chain went through.
         *
         * @param body The body
         * @param <R>  The type of the value produced
         * @return The pipeline
         * @throws IllegalStateException If steps were declared
         */
        public <R> ReactorPipeline<I, R> body(ReactorBody<? super I, R> body) {
            requireNonNull(body, "body");
            if (definition.hasSteps()) {
                throw new IllegalStateException("A pipeline either declares its steps or has a body recording them");
            }
            return new ReactorPipeline<>(definition.settings(false), List.of(), body);
        }

        private <R> Builder<I, R> add(String name, StepKind kind, ReactorAction action) {
            ReactorStep step = new ReactorStep(requireName(name, "step"), kind, null, action);
            return new Builder<>(definition.withSteps(List.of(step)));
        }

        private static Object produced(String name, @Nullable Object value) {
            return requireNonNull(value, () -> "The step " + name + " produced no value");
        }

        private static Mono<Object> required(String name, @Nullable Mono<Object> mono) {
            return requireNonNull(mono, () -> "The step " + name + " gave no publisher")
                    .switchIfEmpty(Mono.error(() -> new NoSuchElementException(
                            "The step " + name + " completed without a value")));
        }

        private static Mono<Object> awaited(String name, @Nullable Publisher<?> publisher, Object value) {
            return Flux.from(requireNonNull(publisher, () -> "The step " + name + " gave no publisher"))
                    .then(Mono.just(value));
        }

    }

}
