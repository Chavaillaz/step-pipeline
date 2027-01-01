package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Pipeline nesting another")
class PipelineNestedTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
            .options(options)
            .check("currency", amount -> true, "unknown currency")
            .check("amount", amount -> amount > 0, "amount must be positive")
            .map("scale", amount -> amount * 10)
            .build();

    Pipeline<Integer, Integer> reading(IOException error) {
        return Pipeline.<Integer>builder("reading")
                .options(options)
                .step("read", amount -> {
                    throw error;
                })
                .build();
    }

    Pipeline<Integer, Integer> interrupted() {
        return Pipeline.<Integer>builder("waiting")
                .options(options)
                .step("wait", amount -> {
                    throw new InterruptedException("Stopped");
                })
                .build();
    }

    Pipeline<Integer, Integer> interruptedInGroup(Executor executor) {
        return Pipeline.<Integer>builder("grouped")
                .options(options)
                .parallel(executor, group -> group
                        .step("wait", amount -> {
                            throw new InterruptedException("Stopped");
                        }))
                .build();
    }

    PipelineOptions writingInterruption(AtomicBoolean interruptedWriting) {
        return options.toBuilder()
                .summaryWriter(report -> interruptedWriting.set(Thread.currentThread().isInterrupted()))
                .build();
    }

    Pipeline<String, Integer> intake(Pipeline<Integer, Integer> nested) {
        return Pipeline.<String>builder("order-intake")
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
            assertThat(intake(validation).run("4")).isEqualTo(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SUCCEEDED), tuple("persist", SUCCEEDED));
            RunReport nested = step(report, "validate").nested();
            assertThat(outcomes(nested)).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
            assertThat(nested.pipeline()).isEqualTo("order-validation");
        }

        @Test
        @DisplayName("Times the steps of a nested run from the start of that run")
        void timesNestedSteps() {
            Pipeline<String, String> checks = Pipeline.<String>builder("checks")
                    .options(options)
                    .step("a", value -> ticker.advanceMillis(1))
                    .step("b", value -> ticker.advanceMillis(1))
                    .build();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("outer")
                    .options(options)
                    .step("parse", value -> ticker.advanceMillis(2))
                    .step("checks", checks)
                    .build();

            pipeline.run("value");

            RunReport report = writer.single();
            assertThat(step(report, "checks").start()).isEqualTo(Duration.ofMillis(2));
            assertThat(step(report, "checks").nested().steps()).extracting(StepResult::start)
                    .containsExactly(Duration.ZERO, Duration.ofMillis(1));
        }

        @Test
        @DisplayName("Passes the value on unchanged when declared as a step, which a condition can skip")
        void keepsValue() {
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("validate", validation).when(amount -> amount < 100)
                    .map("persist", amount -> amount + 1)
                    .build();

            assertThat(intake.run("4")).isEqualTo(5);
            assertThat(intake.run("400")).isEqualTo(401);
            assertThatThrownBy(() -> intake.run("-5"))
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
        @DisplayName("Refuses a condition on a nested run producing the value, naming the step that keeps it")
        void refusesCondition() {
            Pipeline.Builder<Integer, Integer> builder = Pipeline.<Integer>builder("order-intake")
                    .pipeline("validate", validation);

            assertThatIllegalStateException()
                    .isThrownBy(() -> builder.when(amount -> amount > 100))
                    .withMessage("The step validate produces the value of the next steps, so it cannot be skipped: "
                            + "only a step keeping the value can be conditioned, such as one declared through "
                            + "step(...), which runs a nested pipeline as well");
        }

        @Test
        @DisplayName("Rejects its step with the reasons of the nested run, which stops the run")
        void rejects() {
            assertThatThrownBy(() -> intake(validation).run("-5"))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("order-intake [ORD--5] rejected by validate/amount: amount must be positive");

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(report.reason()).isEqualTo("amount must be positive");
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
            assertThat(step(report, "validate").reason()).isEqualTo("amount must be positive");
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", REJECTED), tuple("scale", NOT_RUN));
        }

        @Test
        @DisplayName("Rejects its step with the exception of a nested run rejecting it, whatever its own options")
        void rejectsWithException() {
            IllegalArgumentException blocked = new IllegalArgumentException("blocked customer");
            Pipeline<Integer, Integer> screening = Pipeline.<Integer>builder("screening")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .step("lookup", amount -> {
                        throw blocked;
                    })
                    .build();

            assertThatThrownBy(() -> intake(screening).run("4")).isSameAs(blocked);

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
            Pipeline<Integer, Integer> failing = Pipeline.<Integer>builder("failing")
                    .options(options)
                    .step("call", amount -> {
                        throw down;
                    })
                    .build();

            assertThatThrownBy(() -> intake(failing).run("4")).isSameAs(down);

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(report.error()).isSameAs(down);
            assertThat(step(report, "validate").outcome()).isEqualTo(FAILED);
            assertThat(step(report, "validate").error()).isSameAs(down);
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("call", FAILED));
        }

        @Test
        @DisplayName("Rejects its step when this run takes the exception the nested run failed with as a rejection")
        void rejectsFailure() {
            IllegalArgumentException bad = new IllegalArgumentException("bad amount");
            Pipeline<Integer, Integer> failing = Pipeline.<Integer>builder("failing")
                    .options(options)
                    .step("call", amount -> {
                        throw bad;
                    })
                    .build();
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .map("parse", Integer::parseInt)
                    .pipeline("validate", failing)
                    .map("persist", amount -> amount + 1)
                    .build();

            assertThatThrownBy(() -> intake.run("4")).isSameAs(bad);

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(report.reason()).isEqualTo("bad amount");
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("call", FAILED));
        }

        @Test
        @DisplayName("Throws a checked exception of the nested run as one of its own, naming the nested step")
        void failsChecked() {
            Pipeline<Integer, Integer> failing = Pipeline.<Integer>builder("failing")
                    .options(options)
                    .step("read", amount -> {
                        throw new IOException("disk gone");
                    })
                    .build();

            assertThatThrownBy(() -> intake(failing).run("4"))
                    .isInstanceOf(PipelineException.class)
                    .hasMessage("order-intake [ORD-4] failed at validate/read: IOException: disk gone")
                    .hasCauseInstanceOf(IOException.class);
        }

        @Test
        @DisplayName("Writes no summary for the nested run, even with a writer of its own")
        void writesOneSummary() {
            RecordingWriter own = new RecordingWriter();
            Pipeline<Integer, Integer> nested = Pipeline.<Integer>builder("own")
                    .options(ticker.options(own))
                    .map("double", amount -> amount * 2)
                    .build();

            assertThat(intake(nested).run("4")).isEqualTo(9);

            assertThat(own.reports()).isEmpty();
            assertThat(writer.reports()).hasSize(1);
        }

        @Test
        @DisplayName("Joins the paths of the pipelines nested in nested ones")
        void nestsDeeper() {
            Pipeline<Integer, Integer> outer = Pipeline.<Integer>builder("outer")
                    .options(options)
                    .pipeline("inner", validation)
                    .build();

            assertThatThrownBy(() -> intake(outer).run("-5"))
                    .hasMessage("order-intake [ORD--5] rejected by validate/inner/amount: amount must be positive");
        }

        @Test
        @DisplayName("Runs a nested pipeline in a group, the value passing on unchanged")
        void nestsInGroup() {
            try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("grouped")
                        .options(options)
                        .parallel(executor, group -> group
                                .step("validate", validation)
                                .step("audit", amount -> {
                                }))
                        .build();

                assertThat(pipeline.run(4)).isEqualTo(4);
            }

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("validate", SUCCEEDED), tuple("audit", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).hasSize(3);
        }

        @Test
        @DisplayName("Keeps the interruption of a nested step until the summary is written, as for a step of its own")
        void keepsInterruption() {
            AtomicBoolean interruptedWriting = new AtomicBoolean();
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(writingInterruption(interruptedWriting))
                    .map("parse", Integer::parseInt)
                    .pipeline("validate", interrupted())
                    .build();
            try {
                assertThatThrownBy(() -> intake.run("4"))
                        .isInstanceOf(PipelineException.class)
                        .hasCauseInstanceOf(InterruptedException.class);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
                assertThat(interruptedWriting).isFalse();
            } finally {
                Thread.interrupted();
            }
        }

        @Test
        @DisplayName("Leaves its thread uninterrupted by a step of a group of the nested run, interrupted on its own")
        void leavesRelayedInterruption() {
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                PipelineResult<Integer> result = intake(interruptedInGroup(executor)).evaluate("4");

                assertThat(Thread.interrupted()).isFalse();
                assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                        failed -> assertThat(failed.error()).isInstanceOf(InterruptedException.class));
            }
        }

        @Test
        @DisplayName("Leaves the thread of a group step uninterrupted by a step of a group of the run nested in it")
        void leavesGroupThreadUninterrupted() throws InterruptedException {
            AtomicBoolean keptByStep = new AtomicBoolean();
            CountDownLatch ended = new CountDownLatch(1);
            Executor threadPerTask = task -> Thread.ofPlatform().start(() -> {
                task.run();
                keptByStep.set(Thread.currentThread().isInterrupted());
                ended.countDown();
            });
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("outer")
                        .options(options)
                        .parallel(threadPerTask, group -> group.step("validate", interruptedInGroup(executor)))
                        .build();

                pipeline.evaluate(4);

                assertThat(ended.await(5, SECONDS)).isTrue();
            }
            assertThat(keptByStep).isFalse();
            assertThat(Thread.interrupted()).isFalse();
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Gives the body the value of the nested run, whose report its step carries")
        void runsNested() {
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input)) + 1);

            assertThat(intake.run("4")).isEqualTo(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("validate", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).hasSize(3);
        }

        @Test
        @DisplayName("Throws a rejection of the nested run, which rejects its step")
        void rejects() {
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> {
                        int amount = run.pipeline("validate", validation, Integer.parseInt(input));
                        run.step("persist", () -> amount);
                        return amount;
                    });

            assertThatThrownBy(() -> intake.run("-5"))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("order-intake rejected by validate/amount: amount must be positive");
            assertThat(outcomes(writer.single())).containsExactly(tuple("validate", REJECTED));
        }

        @Test
        @DisplayName("Gives the body the reasons of the nested run in the rejection it can handle")
        void givesRejectionReasons() {
            List<RejectedException> caught = new ArrayList<>();
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> {
                        try {
                            return run.pipeline("validate", validation, Integer.parseInt(input));
                        } catch (RejectedException rejection) {
                            caught.add(rejection);
                            throw rejection;
                        }
                    });

            intake.evaluate("-5");

            assertThat(caught).singleElement().satisfies(rejection -> {
                assertThat(rejection.reason()).isEqualTo("amount must be positive");
                assertThat(rejection).hasMessage("amount must be positive");
            });
        }

        @Test
        @DisplayName("Gives the body the exception the nested run wrapped a rejection in, which it can handle to go on")
        void givesWrappedRejection() {
            Pipeline<Integer, Integer> screening = Pipeline.<Integer>builder("screening")
                    .options(options)
                    .body((amount, run) -> {
                        try {
                            return run.pipeline("validate", validation, amount);
                        } catch (RejectedException rejection) {
                            throw new IllegalArgumentException("order refused", rejection);
                        }
                    });
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> {
                        try {
                            return run.pipeline("screen", screening, Integer.parseInt(input));
                        } catch (IllegalArgumentException refused) {
                            return 0;
                        }
                    });

            assertThat(intake.run("-5")).isZero();
            assertThat(outcomes(writer.single())).containsExactly(tuple("screen", FAILED));
        }

        @Test
        @DisplayName("Fails with a checked exception of the nested run as its own, its step failing with it")
        void failsChecked() {
            IOException gone = new IOException("disk gone");
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("load", reading(gone), Integer.parseInt(input)));

            PipelineResult<Integer> result = intake.evaluate("4");

            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                    failed -> assertThat(failed.error()).isSameAs(gone));
            assertThat(result.report().reason()).isEqualTo("IOException: disk gone");
            assertThat(step(result.report(), "load").error()).isSameAs(gone);
            assertThatThrownBy(() -> intake.run("4"))
                    .isInstanceOfSatisfying(PipelineException.class,
                            thrown -> assertThat(thrown.report()).isEqualTo(writer.reports().getLast()))
                    .hasMessage("order-intake failed at load/read: IOException: disk gone")
                    .hasCause(gone);
        }

        @Test
        @DisplayName("Fails a step around the nested run with its checked exception, as with an unchecked one")
        void failsStepAroundChecked() {
            IOException gone = new IOException("disk gone");
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.step("fetch",
                            () -> run.pipeline("load", reading(gone), Integer.parseInt(input))));

            PipelineResult<Integer> result = intake.evaluate("4");

            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                    failed -> assertThat(failed.error()).isSameAs(gone));
            assertThat(step(result.report(), "fetch").error()).isSameAs(gone);
            assertThat(step(result.report(), "fetch").reason()).isEqualTo("IOException: disk gone");
        }

        @Test
        @DisplayName("Gives the body a checked exception of the nested run in a PipelineException it can handle")
        void handlesChecked() {
            IOException gone = new IOException("disk gone");
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> {
                        try {
                            return run.pipeline("load", reading(gone), Integer.parseInt(input));
                        } catch (PipelineException failure) {
                            assertThat(failure).hasMessage("reading failed at read: IOException: disk gone");
                            return -1;
                        }
                    });

            assertThat(intake.run("4")).isEqualTo(-1);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(step(writer.single(), "load").outcome()).isEqualTo(FAILED);
        }

        @Test
        @DisplayName("Leaves the interruption of a nested step to the body catching it, as for a step of its own")
        void leavesInterruptionToBody() {
            AtomicBoolean interruptedWriting = new AtomicBoolean();
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(writingInterruption(interruptedWriting))
                    .body((input, run) -> {
                        try {
                            return run.pipeline("validate", interrupted(), Integer.parseInt(input));
                        } catch (PipelineException interruption) {
                            return -1;
                        }
                    });

            assertThat(intake.run("4")).isEqualTo(-1);
            assertThat(Thread.interrupted()).isFalse();
            assertThat(interruptedWriting).isFalse();
        }

        @Test
        @DisplayName("Puts the name and key of the outer run in MDC within the nested run, with the path of its steps")
        void putsPathInMdc() {
            Map<String, @Nullable String> fields = new LinkedHashMap<>();
            Pipeline<Integer, Integer> nested = Pipeline.<Integer>builder("order-validation")
                    .options(options)
                    .key(amount -> "inner")
                    .body((amount, run) -> {
                        fields.put("between", MDC.get("pipeline.step"));
                        return run.step("amount", () -> {
                            fields.put("step", MDC.get("pipeline.step"));
                            fields.put("name", MDC.get("pipeline.name"));
                            fields.put("key", MDC.get("pipeline.key"));
                            fields.put("current", StepContext.current().name());
                            return amount;
                        });
                    });

            intake(nested).run("4");

            assertThat(fields).containsOnly(entry("between", "validate"), entry("step", "validate/amount"),
                    entry("name", "order-intake"), entry("key", "ORD-4"), entry("current", "amount"));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Makes the step running a nested run current again, in MDC too, once a nested step ends")
        void restoresOuterStep() {
            Map<String, @Nullable String> fields = new LinkedHashMap<>();
            Pipeline<Integer, Integer> nested = Pipeline.<Integer>builder("order-validation")
                    .options(options)
                    .body((amount, run) -> {
                        int checked = run.step("amount", () -> amount);
                        fields.put("current", StepContext.current().name());
                        fields.put("step", MDC.get("pipeline.step"));
                        StepContext.current().attribute("checked", true);
                        return checked;
                    });

            intake(nested).run("4");

            assertThat(fields).containsOnly(entry("current", "validate"), entry("step", "validate"));
            assertThat(step(writer.single(), "validate").attributes()).containsOnly(entry("checked", true));
        }

        @Test
        @DisplayName("Puts the fields of a nested run in MDC with the prefix of the outermost run")
        void usesOuterPrefix() {
            Map<String, @Nullable String> fields = new LinkedHashMap<>();
            Pipeline<Integer, Integer> nested = Pipeline.<Integer>builder("order-validation")
                    .options(options)
                    .body((amount, run) -> {
                        fields.put("outer", MDC.get("order.step"));
                        fields.put("own", MDC.get("pipeline.step"));
                        return amount;
                    });
            Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
                    .options(options.toBuilder().fieldPrefix("order.").build())
                    .map("parse", Integer::parseInt)
                    .pipeline("validate", nested)
                    .build();

            intake.run("4");

            assertThat(fields).containsOnly(entry("outer", "validate"), entry("own", null));
        }

        @Test
        @DisplayName("Keeps the values the nested run and its steps record in its own report")
        void recordsNestedValues() {
            Pipeline<Integer, Integer> nested = Pipeline.<Integer>builder("order-validation")
                    .options(options)
                    .body((amount, run) -> {
                        run.attribute("rules", 3);
                        return run.step("amount", () -> {
                            StepContext.current().attribute("limit", 100);
                            return amount;
                        });
                    });

            intake(nested).run("4");

            RunReport report = writer.single();
            RunReport within = step(report, "validate").nested();
            assertThat(within).isNotNull();
            assertThat(within.attributes()).containsOnly(entry("rules", 3));
            assertThat(step(within, "amount").attributes()).containsOnly(entry("limit", 100));
            assertThat(report.attributes()).isEmpty();
        }

    }

}
