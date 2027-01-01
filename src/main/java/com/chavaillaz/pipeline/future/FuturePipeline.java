package com.chavaillaz.pipeline.future;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Function;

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
 * A pipeline whose steps return a {@link CompletionStage}, such as the {@link CompletableFuture} of an asynchronous
 * client:
 * <pre>{@code
 * FuturePipeline<OrderMessage, Order> intake = FuturePipeline.<OrderMessage>builder("order-intake")
 *         .key(OrderMessage::id)
 *         .map("parse", parser::parse)
 *         .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
 *         .flatMap("enrich", enricher::enrich)
 *         .step("persist", repository::save)
 *         .build();
 * }</pre>
 * Each call of {@link #run(Object)} or {@link #evaluate(Object)} starts a run, whose summary is written once it
 * completes, or once its future is completed from outside, such as cancelled. A step runs on the thread completing
 * the one before, the first one on the caller's: a step to run on another thread starts its stage there, such as
 * with {@code CompletableFuture.supplyAsync(supplier, executor)}. Immutable, and safe to run from several threads at
 * once.
 *
 * @param <I> The type of the input
 * @param <O> The type of the value produced
 */
public final class FuturePipeline<I extends @Nullable Object, O extends @Nullable Object> {

    private final RunSettings<I> settings;
    private final List<FutureStep> steps;
    private final @Nullable FutureBody<? super I, O> body;

    private FuturePipeline(RunSettings<I> settings, List<FutureStep> steps, @Nullable FutureBody<? super I, O> body) {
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
     * Starts a run of the pipeline on an input, completing with the value produced, or exceptionally as the run
     * ended: with the exception a step failed or was rejected with, unchanged, and a {@link RejectedException}
     * describing the run for a check that did not hold, or for a {@link RejectedException} a step threw, which it then
     * carries as its cause. The summary is written before. Completed from outside, such as cancelled or timed out, the
     * future cancels the run: the summary is written then, and no other step starts.
     *
     * @param input The input of the run
     * @return The future of the run
     */
    public CompletableFuture<O> run(I input) {
        return start(settings.start(input), input, (result, run) -> {
            if (result instanceof PipelineResult.Succeeded<O> succeeded) {
                run.complete(succeeded.value());
            } else {
                run.completeExceptionally(Results.signal(result));
            }
        });
    }

    /**
     * Starts a run of the pipeline on an input, completing with how it ended, and never exceptionally for a step: a
     * stream of messages, for instance, goes on after one is rejected. The summary is written before. Completed from
     * outside, such as cancelled or timed out, the future cancels the run: the summary is written then, and no other
     * step starts.
     *
     * @param input The input of the run
     * @return The future of the run
     */
    public CompletableFuture<PipelineResult<O>> evaluate(I input) {
        return start(settings.start(input), input, (result, run) -> run.complete(result));
    }

    /**
     * Starts a run of the pipeline within a step of another run, which reports the run in place of its summary. It
     * completes with the value produced, or exceptionally as the step ends: rejected by the run, which stops the
     * other, or with the exception the run failed with.
     *
     * @param step  The step running the pipeline
     * @param input The input of the run
     * @return The future of the run
     */
    CompletableFuture<O> runWithin(StepRecord step, I input) {
        return start(settings.startWithin(step, input), input, (result, run) -> {
            switch (result) {
                case PipelineResult.Succeeded<O> succeeded -> run.complete(succeeded.value());
                case PipelineResult.Rejected<O> rejected -> run.completeExceptionally(step.rejectedBy(rejected));
                case PipelineResult.Failed<O> failed -> run.completeExceptionally(failed.error());
            }
        });
    }

    private <T extends @Nullable Object> CompletableFuture<T> start(
            RunJournal journal, I input, BiConsumer<PipelineResult<O>, CompletableFuture<T>> completion) {
        CompletableFuture<T> run = new CompletableFuture<>();
        // Completed from outside, such as cancelled, the future cancels the run: completed by the run itself, it finds
        // the run ended already, its journal being completed first
        run.whenComplete((value, error) -> journal.cancel());
        CompletionStage<O> execution;
        ObservationScope scope = journal.enter();
        try {
            execution = body != null
                    ? requireNonNull(body.process(input, new DefaultFutureRun(journal)), "The body gave no stage")
                    : Erased.of(execute(input, journal));
        } catch (Throwable error) {
            // A CompletableFuture makes every exception a failure, even one the JVM cannot recover from, and so
            // does the run
            execution = failedFuture(error);
        } finally {
            scope.close();
        }
        FutureSteps.whenEnded(execution, (value, failure) -> {
            try {
                completion.accept(failure == null
                        ? journal.completeWith(value)
                        : journal.completeExceptionally(FutureSteps.unwrap(failure)), run);
            } catch (Throwable unexpected) {
                // Thrown out of this callback, it would leave the run pending
                run.completeExceptionally(unexpected);
            }
        });
        return run;
    }

    private CompletableFuture<@Nullable Object> execute(@Nullable Object input, RunJournal journal) {
        CompletableFuture<@Nullable Object> chain = completedFuture(input);
        for (FutureStep step : steps) {
            chain = chain.thenCompose(value -> execute(step, value, journal));
        }
        return chain;
    }

    private static CompletableFuture<@Nullable Object> execute(FutureStep step, @Nullable Object value,
                                                              RunJournal journal) {
        if (journal.ended()) {
            // Cancelled while the step before ran: the steps left do not start, nor are their conditions evaluated
            return failedFuture(journal.endedBefore(step.name()));
        }
        StepPredicate<@Nullable Object> condition = step.condition();
        if (condition != null && journal.mayStart(step.kind())) {
            boolean applies;
            try {
                applies = journal.test(condition, value);
            } catch (Throwable error) {
                Throwable unwrapped = FutureSteps.unwrap(error);
                StepRecord record = journal.startStep(step.name(), step.kind());
                record.end(unwrapped);
                return record.outcome() == StepOutcome.REJECTED && record.continuesRun()
                        ? completedFuture(value)
                        : FutureSteps.failed(unwrapped);
            }
            if (!applies) {
                journal.skip(step.name());
                return completedFuture(value);
            }
        }
        CompletableFuture<@Nullable Object> recorded = FutureSteps.record(journal, step.name(), step.kind(),
                record -> step.action().apply(value, record));
        CompletableFuture<@Nullable Object> ended = FutureSteps.passedOn(recorded);
        return step.kind() == StepKind.TRANSFORM ? ended : ended.thenApply(ignored -> value);
    }

    /**
     * What a declared step runs, given the value of the run and the record of the step.
     */
    @FunctionalInterface
    private interface FutureAction {

        CompletionStage<?> apply(@Nullable Object value, StepRecord record) throws Exception;

    }

    /**
     * A step declared by a builder.
     */
    private record FutureStep(String name, StepKind kind, @Nullable StepPredicate<@Nullable Object> condition,
                              FutureAction action) implements DeclaredStep<FutureStep> {

        @Override
        public FutureStep when(StepPredicate<@Nullable Object> extra) {
            return new FutureStep(name, kind, Definition.and(condition, extra), action);
        }

    }

    /**
     * Builds a pipeline whose steps return a stage. Immutable: each call gives another builder.
     *
     * @param <I> The type of the input
     * @param <O> The type of the value the steps declared so far produce
     */
    public static final class Builder<I extends @Nullable Object, O extends @Nullable Object> {

        private final Definition<I, FutureStep> definition;

        private Builder(Definition<I, FutureStep> definition) {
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
            return add(name, StepKind.TRANSFORM, (value, record) -> completedFuture(function.apply(value)));
        }

        /**
         * Adds a step whose stage produces the value the next steps are given.
         *
         * @param name The name of the step
         * @param step The function giving the stage
         * @param <R>  The type of the value produced
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, R> flatMap(
                String name, StepFunction<? super O, ? extends CompletionStage<? extends R>> step) {
            StepFunction<@Nullable Object, CompletionStage<?>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.TRANSFORM, (value, record) -> function.apply(value));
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
                                                                   FuturePipeline<? super O, ? extends R> pipeline) {
            FuturePipeline<@Nullable Object, @Nullable Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
            return add(name, StepKind.TRANSFORM, (value, record) -> nested.runWithin(record, value));
        }

        /**
         * Adds a step acting on the value through a stage, which is awaited, the value passing on unchanged.
         *
         * @param name The name of the step
         * @param step The function giving the stage, such as saving the value
         * @return The builder
         */
        public Builder<I, O> step(String name, StepFunction<? super O, ? extends CompletionStage<?>> step) {
            StepFunction<@Nullable Object, CompletionStage<?>> function = Erased.of(requireNonNull(step, "step"));
            return add(name, StepKind.ACTION, (value, record) -> function.apply(value));
        }

        /**
         * Adds a step running another pipeline on the value, which passes on unchanged, so that
         * {@link #when(StepPredicate)} can skip it. The nested run is reported and ends the step as with
         * {@link #pipeline(String, FuturePipeline)}.
         *
         * @param name     The name of the step
         * @param pipeline The pipeline to run, whose value is dropped
         * @return The builder
         */
        public Builder<I, O> step(String name, FuturePipeline<? super O, ?> pipeline) {
            FuturePipeline<@Nullable Object, @Nullable Object> nested = Erased.of(requireNonNull(pipeline, "pipeline"));
            return add(name, StepKind.ACTION, (value, record) -> nested.runWithin(record, value));
        }

        /**
         * Adds a rule: a step verifying the value through a stage, which fails with a {@link RejectedException}, or
         * another exception {@link PipelineOptions#isRejection(Throwable) rejecting} it, to refuse it.
         *
         * @param name The name of the rule
         * @param rule The function giving the stage verifying the value
         * @return The builder
         */
        public Builder<I, O> rule(String name, StepFunction<? super O, ? extends CompletionStage<?>> rule) {
            StepFunction<@Nullable Object, CompletionStage<?>> function = Erased.of(requireNonNull(rule, "rule"));
            return add(name, StepKind.RULE, (value, record) -> function.apply(value));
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
                    return completedFuture(value);
                }
                record.reject(because.apply(value));
                return record.continuesRun() ? completedFuture(value) : failedFuture(record.stopRun());
            });
        }

        /**
         * Adds a rule for each element of a list, in its order.
         *
         * @param rules The rules
         * @param name  The function naming the step of a rule
         * @param rule  The function giving the stage applying a rule to the value
         * @param <R>   The type of the rules
         * @return The builder
         */
        public <R extends @Nullable Object> Builder<I, O> rules(
                Iterable<? extends R> rules, Function<? super R, String> name,
                RuleFunction<? super R, ? super O, ? extends CompletionStage<?>> rule) {
            requireNonNull(rules, "rules");
            requireNonNull(name, "name");
            RuleFunction<@Nullable Object, @Nullable Object, CompletionStage<?>> function =
                    Erased.of(requireNonNull(rule, "rule"));
            List<FutureStep> added = new ArrayList<>();
            for (R element : rules) {
                String stepName = requireName(name.apply(element), "step");
                added.add(new FutureStep(stepName, StepKind.RULE, null,
                        (value, record) -> function.apply(element, value)));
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
        public FuturePipeline<I, O> build() {
            return new FuturePipeline<>(definition.settings(true), definition.steps(), null);
        }

        /**
         * Builds a pipeline whose body records the steps whose stages it chains:
         * <pre>{@code
         * FuturePipeline<OrderMessage, Order> intake = FuturePipeline.<OrderMessage>builder("order-intake")
         *         .body((message, run) -> run.step("lookup", () -> customers.find(message.customerId()))
         *                 .thenCompose(customer -> run.step("price", () -> pricing.price(message, customer))));
         * }</pre>
         * Its summary only lists the steps the body started.
         *
         * @param body The body
         * @param <R>  The type of the value produced
         * @return The pipeline
         * @throws IllegalStateException If steps were declared
         */
        public <R extends @Nullable Object> FuturePipeline<I, R> body(FutureBody<? super I, R> body) {
            requireNonNull(body, "body");
            if (definition.hasSteps()) {
                throw new IllegalStateException("A pipeline either declares its steps or has a body recording them");
            }
            return new FuturePipeline<>(definition.settings(false), List.of(), body);
        }

        private <R extends @Nullable Object> Builder<I, R> add(String name, StepKind kind, FutureAction action) {
            FutureStep step = new FutureStep(requireName(name, "step"), kind, null, action);
            return new Builder<>(definition.withSteps(List.of(step)));
        }

    }

}
