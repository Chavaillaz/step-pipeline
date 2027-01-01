package com.chavaillaz.pipeline.future;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.EndlessException;
import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Future pipeline")
class FuturePipelineTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final FuturePipeline<String, Integer> intake = FuturePipeline.<String>builder("intake")
            .options(options)
            .map("parse", Integer::parseInt)
            .check("positive", value -> value > 0, "must be positive")
            .flatMap("double", value -> completedFuture(value * 2))
            .step("persist", value -> completedFuture(null))
            .build();

    /**
     * Waits for a future to fail, and gives the exception it failed with.
     */
    static Throwable failure(CompletableFuture<?> future) {
        Throwable thrown = catchThrowable(future::join);
        return thrown instanceof CompletionException completion ? completion.getCause() : thrown;
    }

    @Nested
    @DisplayName("Declared steps")
    class Declared {

        @Test
        @DisplayName("Completes with the value the steps produced, at once when they all are synchronous")
        void completesValue() {
            assertThat(intake.run("21")).isCompletedWithValue(42);

            assertThat(intake.name()).isEqualTo("intake");
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", SUCCEEDED), tuple("double", SUCCEEDED), tuple("persist", SUCCEEDED));
        }

        @Test
        @DisplayName("Times each step from the start of the run, with the ticker of the options")
        void timesSteps() {
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("timed")
                    .options(options)
                    .flatMap("slow", value -> {
                        ticker.advanceMillis(30);
                        return completedFuture(value);
                    })
                    .flatMap("fast", value -> {
                        ticker.advanceMillis(2);
                        return completedFuture(value);
                    })
                    .build();

            assertThat(pipeline.run("value")).isCompletedWithValue("value");

            assertThat(writer.single().steps()).extracting(StepResult::start, StepResult::duration)
                    .containsExactly(tuple(Duration.ZERO, Duration.ofMillis(30)),
                            tuple(Duration.ofMillis(30), Duration.ofMillis(2)));
        }

        @Test
        @DisplayName("Fails with a rejection naming the step of a check that does not hold")
        void rejectsCheck() {
            assertThat(failure(intake.run("-1"))).isInstanceOf(RejectedException.class)
                    .hasMessage("intake rejected by positive: must be positive");

            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", REJECTED), tuple("double", NOT_RUN), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Completes with how each run ended without failing, a stream going on after a rejection")
        void evaluatesStream() {
            List<Outcome> outcomes = Stream.of("1", "-1", "x", "2")
                    .map(intake::evaluate)
                    .map(CompletableFuture::join)
                    .map(PipelineResult::outcome)
                    .toList();

            assertThat(outcomes).containsExactly(Outcome.SUCCEEDED, Outcome.REJECTED, Outcome.FAILED,
                    Outcome.SUCCEEDED);
        }

        @Test
        @DisplayName("Fails with the exception a step failed with, unchanged, even checked")
        void failsUnchanged() {
            IOException thrown = new IOException("Disk full");
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("io")
                    .options(options)
                    .flatMap("write", value -> CompletableFuture.<String>failedFuture(thrown))
                    .build();

            assertThat(failure(pipeline.run("id"))).isSameAs(thrown);
            assertThat(outcomes(writer.single())).containsExactly(tuple("write", FAILED));
        }

        @Test
        @DisplayName("Records the exception a dependent stage failed with, rather than the one wrapping it")
        void unwrapsDependentStage() {
            IllegalStateException thrown = new IllegalStateException("Service down");
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("wrapped")
                    .options(options)
                    .flatMap("lookup", value -> CompletableFuture.<String>failedFuture(thrown)
                            .thenApply(Function.identity()))
                    .build();

            assertThat(failure(pipeline.run("id"))).isSameAs(thrown);
            RunReport report = writer.single();
            assertThat(report.steps().getFirst().error()).isSameAs(thrown);
            assertThat(report.reason()).isEqualTo("IllegalStateException: Service down");
        }

        @Test
        @DisplayName("Records the exception a condition joining a stage failed with, rather than the one wrapping it")
        void unwrapsCondition() {
            IOException thrown = new IOException("Service down");
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("joining")
                    .options(options.toBuilder().rejectOn(IOException.class).build())
                    .step("lookup", value -> completedFuture(null))
                    .when(value -> CompletableFuture.<Boolean>failedFuture(thrown).join())
                    .build();

            assertThat(failure(pipeline.run("id"))).isSameAs(thrown);
            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("lookup", REJECTED));
            assertThat(report.steps().getFirst().error()).isSameAs(thrown);
            assertThat(report.decidingPaths()).containsExactly("lookup");
        }

        @Test
        @DisplayName("Fails a step giving no stage, and passes a null value on")
        void checksStages() {
            FuturePipeline<String, String> missing = FuturePipeline.<String>builder("missing")
                    .options(options)
                    .<String>flatMap("lookup", value -> null)
                    .build();
            FuturePipeline<String, String> empty = FuturePipeline.<String>builder("empty")
                    .options(options)
                    .<String>flatMap("lookup", value -> completedFuture(null))
                    .step("persist", value -> completedFuture(value))
                    .build();

            assertThat(failure(missing.run("id"))).isInstanceOf(NullPointerException.class)
                    .hasMessage("The step lookup gave no stage");
            assertThat(empty.run("id")).isCompletedWithValue(null);
            assertThat(writer.reports()).extracting(RunReport::outcome)
                    .containsExactly(Outcome.FAILED, Outcome.SUCCEEDED);
        }

        @Test
        @DisplayName("Awaits the stage of a step, the value passing on unchanged, and skips one whose condition fails")
        void awaitsAndSkips() {
            AtomicBoolean saved = new AtomicBoolean();
            FuturePipeline<Integer, Integer> pipeline = FuturePipeline.<Integer>builder("save")
                    .options(options)
                    .step("save", value -> CompletableFuture.supplyAsync(() -> {
                        saved.set(true);
                        return "saved";
                    }))
                    .step("alert", value -> completedFuture(null)).when(value -> value > 100)
                    .build();

            assertThat(pipeline.run(5).join()).isEqualTo(5);
            assertThat(saved).isTrue();
            assertThat(outcomes(writer.single())).containsExactly(tuple("save", SUCCEEDED), tuple("alert", SKIPPED));
        }

        @Test
        @DisplayName("Runs a step on the thread completing the one before")
        void continuesOnThread() {
            CompletableFuture<Void> released = new CompletableFuture<>();
            AtomicReference<String> thread = new AtomicReference<>();
            try (ExecutorService executor = Executors.newSingleThreadExecutor(task -> new Thread(task, "lookup"))) {
                FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("threads")
                        .options(options)
                        .flatMap("lookup", value -> released.thenApplyAsync(ignored -> value + "!", executor))
                        .map("upper", value -> {
                            thread.set(Thread.currentThread().getName());
                            return value.toUpperCase(Locale.ROOT);
                        })
                        .build();

                CompletableFuture<String> run = pipeline.run("value");
                released.complete(null);

                assertThat(run.join()).isEqualTo("VALUE!");
            }
            assertThat(thread).hasValue("lookup");
            assertThat(outcomes(writer.single())).containsExactly(tuple("lookup", SUCCEEDED),
                    tuple("upper", SUCCEEDED));
        }

        @Test
        @DisplayName("Cancels the run of a cancelled future, leaving the stage of its step and starting no other, "
                + "nor testing its condition")
        void cancelsRun() {
            CompletableFuture<String> lookup = new CompletableFuture<>();
            AtomicBoolean persisted = new AtomicBoolean();
            AtomicBoolean tested = new AtomicBoolean();
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("slow")
                    .options(options)
                    .flatMap("lookup", value -> lookup)
                    .step("persist", value -> {
                        persisted.set(true);
                        return completedFuture(null);
                    })
                    .when(value -> {
                        tested.set(true);
                        return true;
                    })
                    .build();

            pipeline.run("value").cancel(true);

            assertThat(lookup).isNotCancelled();
            lookup.complete("found");
            assertThat(persisted).isFalse();
            assertThat(tested).isFalse();
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(tuple("lookup", CANCELLED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Cancels the run its future timed out for")
        void timesOut() throws InterruptedException {
            CountDownLatch written = new CountDownLatch(1);
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("slow")
                    .options(options.toBuilder().summaryWriter(report -> {
                        writer.write(report);
                        written.countDown();
                    }).build())
                    .flatMap("lookup", value -> new CompletableFuture<String>())
                    .build();

            CompletableFuture<String> run = pipeline.run("value").orTimeout(10, TimeUnit.MILLISECONDS);

            assertThat(failure(run)).isInstanceOf(TimeoutException.class);
            assertThat(written.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(writer.single().outcome()).isEqualTo(Outcome.CANCELLED);
        }

        @Test
        @DisplayName("Runs the rules following a rejection when the pipeline continues after one")
        void continuesRules() {
            FuturePipeline<Integer, Integer> pipeline = FuturePipeline.<Integer>builder("rules")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .check("positive", value -> value > 0, value -> value + " is not positive")
                    .rules(List.of(2, 3), divisor -> "divisible by " + divisor, (divisor, value) ->
                            value % divisor == 0
                                    ? completedFuture(null)
                                    : failedFuture(new RejectedException("not " + divisor)))
                    .rule("contextual", value -> completedFuture(null))
                    .step("persist", value -> completedFuture(null))
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate(-3).join();

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(outcomes(result.report())).containsExactly(tuple("positive", REJECTED),
                    tuple("divisible by 2", REJECTED), tuple("divisible by 3", SUCCEEDED),
                    tuple("contextual", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(result.report().reason()).isEqualTo("-3 is not positive; not 2");
        }

        @Test
        @DisplayName("Records the attributes given from the callbacks of a stage to the context its function captured")
        void recordsAttributes() {
            CompletableFuture<String> found = new CompletableFuture<>();
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("attributes")
                    .options(options)
                    .flatMap("lookup", value -> {
                        StepContext step = StepContext.current();
                        return found.thenApply(customer -> {
                            step.attribute("customer", customer);
                            return customer;
                        });
                    })
                    .map("upper", value -> value.toUpperCase(Locale.ROOT))
                    .build();

            CompletableFuture<String> run = pipeline.run("value");
            found.complete("c-42");

            assertThat(run).isCompletedWithValue("C-42");
            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("customer", "c-42");
        }

        @Test
        @DisplayName("Fails the step whose condition throws, and goes on past a rule whose condition rejects")
        void failsCondition() {
            FuturePipeline<Integer, Integer> failing = FuturePipeline.<Integer>builder("conditions")
                    .options(options)
                    .step("alert", value -> completedFuture(null))
                    .when(value -> {
                        throw new IllegalStateException("No threshold");
                    })
                    .build();
            FuturePipeline<Integer, Integer> rejecting = FuturePipeline.<Integer>builder("rejecting")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .rule("known", value -> completedFuture(null))
                    .when(value -> {
                        throw new RejectedException("unknown");
                    })
                    .check("positive", value -> value > 0, "must be positive")
                    .build();

            assertThat(failure(failing.run(5))).isInstanceOf(IllegalStateException.class).hasMessage("No threshold");
            assertThat(outcomes(writer.reports().getFirst())).containsExactly(tuple("alert", FAILED));
            assertThat(outcomes(rejecting.evaluate(5).join().report()))
                    .containsExactly(tuple("known", REJECTED), tuple("positive", SUCCEEDED));
        }

        @Test
        @DisplayName("Puts the name and key of the run in MDC for its conditions, and removes them even when one throws")
        void putsFieldsDuringConditions() {
            List<Map<String, String>> fields = new ArrayList<>();
            CompletableFuture<Void> late = new CompletableFuture<>();
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("intake")
                    .options(options)
                    .key(value -> "ORD-" + value)
                    .step("lookup", value -> late)
                    .when(value -> fields.add(MDC.getCopyOfContextMap()))
                    .step("alert", value -> completedFuture(null))
                    .when(value -> {
                        fields.add(MDC.getCopyOfContextMap());
                        throw new IllegalStateException("No threshold");
                    })
                    .build();

            CompletableFuture<String> run = pipeline.run("4");
            late.complete(null);

            assertThat(failure(run)).hasMessage("No threshold");
            assertThat(fields).hasSize(2).allSatisfy(seen -> assertThat(seen)
                    .containsOnly(entry("pipeline.name", "intake"), entry("pipeline.key", "ORD-4")));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Records an error the JVM cannot recover from as a failure, as a CompletableFuture does")
        void recordsFatalError() {
            FuturePipeline<String, String> step = FuturePipeline.<String>builder("step")
                    .options(options)
                    .step("deep", value -> {
                        throw new StackOverflowError("Too deep");
                    })
                    .build();
            FuturePipeline<String, String> condition = FuturePipeline.<String>builder("condition")
                    .options(options)
                    .step("alert", value -> completedFuture(null))
                    .when(value -> {
                        throw new StackOverflowError("No threshold");
                    })
                    .build();
            FuturePipeline<String, String> body = FuturePipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> {
                        throw new StackOverflowError("No chain");
                    });

            assertThat(failure(step.run("value"))).isInstanceOf(StackOverflowError.class).hasMessage("Too deep");
            assertThat(failure(condition.run("value"))).isInstanceOf(StackOverflowError.class)
                    .hasMessage("No threshold");
            assertThat(failure(body.run("value"))).isInstanceOf(StackOverflowError.class).hasMessage("No chain");

            assertThat(writer.reports()).extracting(RunReport::outcome)
                    .containsExactly(Outcome.FAILED, Outcome.FAILED, Outcome.FAILED);
            assertThat(outcomes(writer.reports().get(0))).containsExactly(tuple("deep", FAILED));
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("alert", FAILED));
        }

        @Test
        @DisplayName("Completes a run failing with an exception that a dependent stage cannot wrap, as it writes it")
        void completesEndlessException() {
            EndlessException thrown = new EndlessException();
            CompletableFuture<Void> late = new CompletableFuture<>();
            FuturePipeline<String, String> step = FuturePipeline.<String>builder("step")
                    .options(options)
                    .step("persist", value -> late)
                    .step("notify", value -> completedFuture(null))
                    .build();
            FuturePipeline<String, String> condition = FuturePipeline.<String>builder("condition")
                    .options(options)
                    .step("alert", value -> completedFuture(null))
                    .when(value -> {
                        throw thrown;
                    })
                    .build();
            FuturePipeline<String, Boolean> body = FuturePipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> run.check("open", () -> {
                        throw thrown;
                    }, "must be open"));

            CompletableFuture<PipelineResult<String>> stepRun = step.evaluate("value");
            late.completeExceptionally(thrown);

            assertThat(stepRun).isCompletedWithValueMatching(result -> result.report().error() == thrown);
            assertThat(outcomes(writer.single())).containsExactly(tuple("persist", FAILED), tuple("notify", NOT_RUN));
            assertThat(condition.evaluate("value"))
                    .isCompletedWithValueMatching(result -> result.report().error() == thrown);
            assertThat(body.evaluate("value"))
                    .isCompletedWithValueMatching(result -> result.report().error() == thrown);
        }

        @Test
        @DisplayName("Completes a run whose recording throws, rather than leaving it pending")
        void completesFailedRecording() {
            // The guard of the condition rethrows an error the JVM cannot recover from, out of the callbacks
            PipelineOptions fatal = options.toBuilder().rejectOn(error -> {
                if (error instanceof IllegalStateException) {
                    throw new OutOfMemoryError("Simulated");
                }
                return false;
            }).build();
            FuturePipeline<String, String> step = FuturePipeline.<String>builder("step")
                    .options(fatal)
                    .<String>flatMap("lookup", value -> failedFuture(new IllegalStateException("Service down")))
                    .build();
            FuturePipeline<String, String> body = FuturePipeline.<String>builder("body")
                    .options(fatal)
                    .body((input, run) -> failedFuture(new IllegalStateException("Service down")));

            CompletableFuture<String> stepRun = step.run("value");
            CompletableFuture<String> bodyRun = body.run("value");

            assertThat(stepRun).isCompletedExceptionally();
            assertThat(bodyRun).isCompletedExceptionally();
            assertThat(failure(stepRun)).isInstanceOf(OutOfMemoryError.class);
            assertThat(failure(bodyRun)).isInstanceOf(OutOfMemoryError.class);
        }

        @Test
        @DisplayName("Refuses a condition on a step producing the value of the next ones")
        void refusesConditionOnMap() {
            FuturePipeline.Builder<String, Integer> builder = FuturePipeline.<String>builder("map")
                    .map("parse", Integer::parseInt);

            assertThatIllegalStateException().isThrownBy(() -> builder.when(value -> true));
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Records the steps whose stages the body chains")
        void recordsSteps() {
            FuturePipeline<String, Integer> pipeline = FuturePipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> run.step("parse", () -> completedFuture(Integer.parseInt(input)))
                            .thenCompose(value -> run.step("double", () -> completedFuture(value * 2))));

            assertThat(pipeline.run("21")).isCompletedWithValue(42);
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Records steps running at once")
        void recordsParallelSteps() {
            CompletableFuture<String> stock = new CompletableFuture<>();
            CompletableFuture<String> fraud = new CompletableFuture<>();
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("parallel")
                    .options(options)
                    .body((input, run) -> run.step("reserve", () -> stock)
                            .thenCombine(run.step("score", () -> fraud), (reserved, score) -> reserved + "/" + score));

            CompletableFuture<String> run = pipeline.run("order");
            fraud.complete("low risk");
            stock.complete("reserved");

            assertThat(run).isCompletedWithValue("reserved/low risk");
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", SUCCEEDED),
                    tuple("score", SUCCEEDED));
        }

        @Test
        @DisplayName("Makes a step current while its code is called")
        void currentWhileCalled() {
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("called")
                    .options(options)
                    .body((input, run) -> run.step("lookup", () -> {
                        StepContext.current().attribute("step", StepContext.current().name());
                        return completedFuture(input);
                    }));

            assertThat(pipeline.run("C-42")).isCompletedWithValue("C-42");
            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("step", "lookup");
        }

        @Test
        @DisplayName("Records what a step gives its context, the key, the skipped steps and the run's values")
        void recordsDetails() {
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("details")
                    .options(options)
                    .body((input, run) -> {
                        assertThat(run.pipeline()).isEqualTo("details");
                        run.key(input);
                        run.attribute("source", "queue").note("received");
                        run.skip("alert");
                        return run.step("lookup", () -> {
                            run.attribute("customer", "C-42");
                            return completedFuture("C-42");
                        });
                    });

            assertThat(pipeline.run("K-1")).isCompletedWithValue("C-42");
            RunReport report = writer.single();
            assertThat(report.key()).isEqualTo("K-1");
            assertThat(report.attributes()).containsEntry("source", "queue");
            assertThat(report.notes()).extracting(Note::message).containsExactly("received");
            assertThat(report.steps().get(1).attributes()).containsEntry("customer", "C-42");
            assertThat(outcomes(report)).containsExactly(tuple("alert", SKIPPED), tuple("lookup", SUCCEEDED));
        }

        @Test
        @DisplayName("Rejects with a check, and goes on through the rules when the pipeline continues")
        void checksAndContinues() {
            FuturePipeline<Integer, Integer> stopping = FuturePipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .thenCompose(holds -> run.step("persist", () -> completedFuture(input))));
            FuturePipeline<Integer, Integer> continuing = FuturePipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .thenCompose(holds -> run.rule("even",
                                    () -> failedFuture(new RejectedException("must be even"))))
                            .thenCompose(ignored -> run.rule("odd", () -> completedFuture(input)))
                            .thenCompose(ignored -> run.step("persist", () -> completedFuture(input))));

            assertThat(failure(stopping.run(-1))).isInstanceOf(RejectedException.class)
                    .hasMessage("stopping rejected by positive: must be positive");
            assertThat(failure(continuing.run(-1))).isInstanceOf(RejectedException.class);

            assertThat(outcomes(writer.reports().get(0))).containsExactly(tuple("positive", REJECTED));
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("positive", REJECTED),
                    tuple("even", REJECTED), tuple("odd", SUCCEEDED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Completes with whether a check holds, and fails with its reason when it does not")
        void completesCheck() {
            FuturePipeline<Integer, Boolean> continuing = FuturePipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive"));
            AtomicReference<Throwable> seen = new AtomicReference<>();
            FuturePipeline<Integer, Boolean> stopping = FuturePipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .whenComplete((holds, error) -> seen.set(error)));

            assertThat(continuing.run(1)).isCompletedWithValue(true);
            assertThat(continuing.evaluate(-1).join().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(stopping.evaluate(-1).join().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(seen.get()).isInstanceOf(RejectedException.class).hasMessage("must be positive");
        }

        @Test
        @DisplayName("Fails a check with the exception its condition threw, as a step does, not wrapped")
        void failsCheckUnwrapped() {
            IOException unreachable = new IOException("Limits unreachable");
            AtomicReference<Throwable> seen = new AtomicReference<>();
            FuturePipeline<Integer, Boolean> pipeline = FuturePipeline.<Integer>builder("limits")
                    .options(options)
                    .body((input, run) -> run.check("limit", () -> {
                        throw unreachable;
                    }, "over the limit").whenComplete((holds, error) -> seen.set(error)));

            assertThat(failure(pipeline.run(5))).isSameAs(unreachable);
            assertThat(seen.get()).isSameAs(unreachable);
        }

        @Test
        @DisplayName("Refuses a check without reason when called, rather than rejecting without one")
        void refusesCheckWithoutReason() {
            FuturePipeline<String, Boolean> pipeline = FuturePipeline.<String>builder("unexplained")
                    .options(options)
                    .body((input, run) -> run.check("credit", () -> false, null));

            assertThat(failure(pipeline.run("value"))).isInstanceOf(NullPointerException.class).hasMessage("reason");
        }

        @Test
        @DisplayName("Fails a run whose body throws, or gives no stage")
        void failsStarting() {
            FuturePipeline<String, String> throwing = FuturePipeline.<String>builder("broken")
                    .options(options)
                    .body((input, run) -> {
                        throw new IllegalStateException("No chain");
                    });
            FuturePipeline<String, String> missing = FuturePipeline.<String>builder("missing")
                    .options(options)
                    .body((input, run) -> null);

            assertThat(failure(throwing.run("value"))).isInstanceOf(IllegalStateException.class)
                    .hasMessage("No chain");
            assertThat(failure(missing.run("value"))).isInstanceOf(NullPointerException.class)
                    .hasMessage("The body gave no stage");
            assertThat(writer.reports()).extracting(RunReport::outcome)
                    .containsExactly(Outcome.FAILED, Outcome.FAILED);
        }

        @Test
        @DisplayName("Cancels a step started once its run ended, without calling its code")
        void refusesLateStep() {
            AtomicReference<FutureRun> kept = new AtomicReference<>();
            FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("late")
                    .options(options)
                    .body((input, run) -> {
                        kept.set(run);
                        return completedFuture(input);
                    });
            AtomicBoolean called = new AtomicBoolean();

            assertThat(pipeline.run("value")).isCompletedWithValue("value");
            CompletableFuture<Object> late = kept.get().step("audit", () -> {
                called.set(true);
                return completedFuture(null);
            });

            assertThat(late).isCancelled();
            assertThat(called).isFalse();
            assertThat(outcomes(writer.single())).isEmpty();
        }

    }

}
