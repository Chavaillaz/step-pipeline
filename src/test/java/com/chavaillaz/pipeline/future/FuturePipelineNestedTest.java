package com.chavaillaz.pipeline.future;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Future pipeline nesting another")
class FuturePipelineNestedTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final FuturePipeline<Integer, Integer> validation = FuturePipeline.<Integer>builder("order-validation")
            .options(options)
            .check("currency", amount -> true, "unknown currency")
            .check("amount", amount -> amount > 0, "amount must be positive")
            .map("scale", amount -> amount * 10)
            .build();

    /**
     * Waits for a future to fail, and gives the exception it failed with.
     */
    static Throwable failure(CompletableFuture<?> future) {
        Throwable thrown = catchThrowable(future::join);
        return thrown instanceof CompletionException completion ? completion.getCause() : thrown;
    }

    /**
     * Cancels a run once a step of it started, as its caller would from another thread at that time.
     */
    static PipelineObserver cancellingAt(String name, AtomicReference<CompletableFuture<Integer>> running) {
        return run -> new RunObservation() {

            @Override
            public StepObservation startStep(StepStart step) {
                return new StepObservation() {

                    @Override
                    public ObservationScope makeCurrent() {
                        if (step.name().equals(name)) {
                            running.get().cancel(true);
                        }
                        return () -> {
                        };
                    }

                    @Override
                    public void end(StepResult result) {
                    }

                };
            }

            @Override
            public ObservationScope makeCurrent() {
                return () -> {
                };
            }

            @Override
            public void end(RunReport report) {
            }

        };
    }

    FuturePipeline<String, Integer> intake(FuturePipeline<Integer, Integer> nested) {
        return FuturePipeline.<String>builder("order-intake")
                .options(options)
                .key(value -> "ORD-" + value)
                .map("parse", Integer::parseInt)
                .pipeline("validate", nested)
                .map("persist", amount -> amount + 1)
                .build();
    }

    @Nested
    @DisplayName("Declared")
    class Declared {

        @Test
        @DisplayName("Gives the next steps the value of the nested run, whose report its step carries")
        void runsNested() {
            assertThat(intake(validation).run("4")).isCompletedWithValue(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SUCCEEDED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
        }

        @Test
        @DisplayName("Passes the value on unchanged when declared as a step, which a condition can skip")
        void keepsValue() {
            FuturePipeline<String, Integer> intake = FuturePipeline.<String>builder("order-intake")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("validate", validation).when(amount -> amount < 100)
                    .map("persist", amount -> amount + 1)
                    .build();

            assertThat(intake.run("4")).isCompletedWithValue(5);
            assertThat(intake.run("400")).isCompletedWithValue(401);
            assertThat(failure(intake.run("-5")))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("order-intake rejected by validate/amount: amount must be positive");

            List<RunReport> reports = writer.reports();
            assertThat(outcomes(step(reports.get(0), "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
            assertThat(outcomes(reports.get(1))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SKIPPED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(reports.get(2))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Rejects its step with the reasons of the nested run, which stops the run")
        void rejects() {
            assertThat(failure(intake(validation).run("-5")))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("order-intake [ORD--5] rejected by validate/amount: amount must be positive");

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", REJECTED), tuple("scale", NOT_RUN));
        }

        @Test
        @DisplayName("Rejects its step with the exception of a nested run rejecting it, whatever its own options")
        void rejectsWithException() {
            IllegalArgumentException blocked = new IllegalArgumentException("blocked customer");
            FuturePipeline<Integer, Integer> screening = FuturePipeline.<Integer>builder("screening")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .flatMap("lookup", amount -> CompletableFuture.<Integer>failedFuture(blocked))
                    .build();

            assertThat(failure(intake(screening).run("4"))).isSameAs(blocked);

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(step(report, "validate").outcome()).isEqualTo(REJECTED);
            assertThat(step(report, "validate").error()).isSameAs(blocked);
            assertThat(step(report, "validate").reason()).isEqualTo("blocked customer");
        }

        @Test
        @DisplayName("Fails its step with the exception the nested run failed with")
        void fails() {
            IllegalStateException down = new IllegalStateException("service down");
            FuturePipeline<Integer, Integer> failing = FuturePipeline.<Integer>builder("failing")
                    .options(options)
                    .flatMap("call", amount -> CompletableFuture.<Integer>failedFuture(down))
                    .build();

            assertThat(failure(intake(failing).run("4"))).isSameAs(down);

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(step(report, "validate").error()).isSameAs(down);
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("call", FAILED));
        }

        @Test
        @DisplayName("Cancels the nested run with its step, the nested steps left not starting")
        void cancels() {
            CompletableFuture<Integer> lookup = new CompletableFuture<>();
            AtomicBoolean checked = new AtomicBoolean();
            FuturePipeline<Integer, Integer> waiting = FuturePipeline.<Integer>builder("waiting")
                    .options(options)
                    .flatMap("lookup", amount -> lookup)
                    .step("check", amount -> {
                        checked.set(true);
                        return completedFuture(null);
                    })
                    .build();

            intake(waiting).run("4").cancel(true);
            lookup.complete(4);

            assertThat(checked).isFalse();
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", CANCELLED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("lookup", CANCELLED), tuple("check", NOT_RUN));
        }

        @Test
        @DisplayName("Cancels at once a nested run starting once its step is cancelled, none of its steps starting")
        void cancelsLateRun() {
            CompletableFuture<Integer> parsed = new CompletableFuture<>();
            AtomicReference<CompletableFuture<Integer>> running = new AtomicReference<>();
            AtomicBoolean checked = new AtomicBoolean();
            FuturePipeline<Integer, Integer> nested = FuturePipeline.<Integer>builder("order-validation")
                    .options(options)
                    .step("check", amount -> {
                        checked.set(true);
                        return completedFuture(null);
                    })
                    .build();
            FuturePipeline<String, Integer> intake = FuturePipeline.<String>builder("order-intake")
                    .options(options.toBuilder().observer(cancellingAt("validate", running)).build())
                    .flatMap("parse", value -> parsed)
                    .pipeline("validate", nested)
                    .build();

            running.set(intake.run("4"));
            parsed.complete(4);

            assertThat(checked).isFalse();
            assertThat(running.get()).isCancelled();
            assertThat(outcomes(writer.single())).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", CANCELLED));
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Gives the body the value of the nested run, whose report its step carries")
        void runsNested() {
            FuturePipeline<String, Integer> intake = FuturePipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .thenApply(amount -> amount + 1));

            assertThat(intake.run("4")).isCompletedWithValue(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("validate", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).hasSize(3);
        }

        @Test
        @DisplayName("Fails with a rejection of the nested run, which rejects its step")
        void rejects() {
            FuturePipeline<String, Integer> intake = FuturePipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .thenCompose(amount -> run.step("persist", () -> completedFuture(amount))));

            assertThat(failure(intake.run("-5")))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("order-intake rejected by validate/amount: amount must be positive");
            assertThat(outcomes(writer.single())).containsExactly(tuple("validate", REJECTED));
        }

        @Test
        @DisplayName("Cancels the nested run of a step whose future the body times out, its steps left not starting")
        void cancelsWithStep() {
            CompletableFuture<Integer> score = new CompletableFuture<>();
            CompletableFuture<Integer> saved = new CompletableFuture<>();
            AtomicBoolean blocked = new AtomicBoolean();
            FuturePipeline<Integer, Integer> screening = FuturePipeline.<Integer>builder("screening")
                    .options(options)
                    .flatMap("score", amount -> score)
                    .step("block", amount -> {
                        blocked.set(true);
                        return completedFuture(null);
                    })
                    .build();
            FuturePipeline<Integer, Integer> intake = FuturePipeline.<Integer>builder("order-intake")
                    .options(options)
                    .body((amount, run) -> {
                        CompletableFuture<Integer> screened = run.pipeline("screen", screening, amount);
                        CompletableFuture<Integer> order = screened.exceptionally(error -> amount)
                                .thenCompose(accepted -> run.step("persist", () -> saved));
                        screened.completeExceptionally(new TimeoutException());
                        return order;
                    });

            CompletableFuture<Integer> run = intake.run(4);
            assertThat(score).isNotDone();
            score.complete(100);
            saved.complete(4);

            assertThat(run).isCompletedWithValue(4);
            assertThat(blocked).isFalse();
            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("screen", CANCELLED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(step(report, "screen").nested())).containsExactly(
                    tuple("score", CANCELLED), tuple("block", NOT_RUN));
        }

        @Test
        @DisplayName("Puts the name and key of the outer run in MDC within the nested run, with the path of its steps")
        void putsPathInMdc() {
            Map<String, @Nullable String> fields = new LinkedHashMap<>();
            FuturePipeline<Integer, Integer> nested = FuturePipeline.<Integer>builder("order-validation")
                    .options(options)
                    .body((amount, run) -> run.step("amount", () -> {
                        fields.put("step", MDC.get("pipeline.step"));
                        fields.put("name", MDC.get("pipeline.name"));
                        fields.put("key", MDC.get("pipeline.key"));
                        return completedFuture(amount);
                    }));

            assertThat(intake(nested).run("4")).isCompletedWithValue(5);

            assertThat(fields).containsOnly(entry("step", "validate/amount"), entry("name", "order-intake"),
                    entry("key", "ORD-4"));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Puts the name and key of the outer run in MDC for the conditions of the nested run, with its step")
        void putsOuterStepInMdc() {
            AtomicReference<@Nullable Map<String, String>> fields = new AtomicReference<>();
            CompletableFuture<Void> late = new CompletableFuture<>();
            FuturePipeline<Integer, Integer> nested = FuturePipeline.<Integer>builder("order-validation")
                    .options(options)
                    .step("lookup", amount -> late)
                    .step("alert", amount -> completedFuture(null))
                    .when(amount -> {
                        fields.set(MDC.getCopyOfContextMap());
                        return true;
                    })
                    .build();

            CompletableFuture<Integer> run = intake(nested).run("4");
            late.complete(null);

            assertThat(run).isCompletedWithValue(5);
            assertThat(fields.get()).containsOnly(entry("pipeline.name", "order-intake"),
                    entry("pipeline.key", "ORD-4"), entry("pipeline.step", "validate"));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

    }

}
