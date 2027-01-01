package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Pipeline with a body")
class PipelineBodyTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    /**
     * Tells whether the code calling it runs outside of any step, in the context and in MDC.
     */
    static boolean outsideSteps() {
        return StepContext.current().name().isEmpty() && MDC.get("pipeline.step") == null;
    }

    @Test
    @DisplayName("Records the steps the body calls, each giving back what its code returns")
    void recordsSteps() {
        List<String> saved = new ArrayList<>();
        Pipeline<String, Integer> pipeline = Pipeline.<String>builder("body")
                .options(options)
                .body((input, run) -> {
                    assertThat(run.pipeline()).isEqualTo("body");
                    int parsed = run.step("parse", () -> Integer.parseInt(input));
                    int doubled = run.step("double", () -> parsed * 2);
                    run.step("save", () -> {
                        saved.add(String.valueOf(doubled));
                    });
                    return doubled;
                });

        assertThat(pipeline.run("21")).isEqualTo(42);
        assertThat(saved).containsExactly("42");
        assertThat(outcomes(writer.single())).containsExactly(
                tuple("parse", SUCCEEDED), tuple("double", SUCCEEDED), tuple("save", SUCCEEDED));
    }

    @Test
    @DisplayName("Records the steps the body runs at once on other threads, whose values it combines")
    void recordsStepsAtOnce() {
        CyclicBarrier together = new CyclicBarrier(2);
        Pipeline<String, String> pipeline = Pipeline.<String>builder("quote")
                .options(options)
                .body((input, run) -> {
                    try (ExecutorService executor = Executors.newFixedThreadPool(2)) {
                        Future<String> customer = executor.submit(() -> run.step("customer", () -> {
                            together.await(10, TimeUnit.SECONDS);
                            return StepContext.current().name();
                        }));
                        Future<String> price = executor.submit(() -> run.step("price", () -> {
                            together.await(10, TimeUnit.SECONDS);
                            return StepContext.current().name();
                        }));
                        return customer.get() + ", " + price.get();
                    }
                });

        assertThat(pipeline.run("value")).isEqualTo("customer, price");
        assertThat(outcomes(writer.single())).containsExactlyInAnyOrder(
                tuple("customer", SUCCEEDED), tuple("price", SUCCEEDED));
    }

    @Test
    @DisplayName("Times each step from the start of the run, the time between the steps included")
    void timesSteps() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("timed")
                .options(options)
                .body((input, run) -> {
                    run.step("first", () -> ticker.advanceMillis(2));
                    ticker.advanceMillis(1);
                    return run.step("second", () -> {
                        ticker.advanceMillis(3);
                        return input;
                    });
                });

        pipeline.run("value");

        assertThat(writer.single().steps())
                .extracting(StepResult::name, StepResult::start, StepResult::duration)
                .containsExactly(tuple("first", Duration.ZERO, Duration.ofMillis(2)),
                        tuple("second", Duration.ofMillis(3), Duration.ofMillis(3)));
    }

    @Test
    @DisplayName("Tells the body that a check holds, and runs the code after each step outside of it")
    void leavesStepAfterwards() {
        List<Boolean> outside = new ArrayList<>();
        List<Boolean> checks = new ArrayList<>();
        Pipeline<String, Integer> pipeline = Pipeline.<String>builder("after")
                .options(options)
                .body((input, run) -> {
                    int parsed = run.step("parse", () -> Integer.parseInt(input));
                    outside.add(outsideSteps());
                    run.step("audit", () -> {
                    });
                    outside.add(outsideSteps());
                    run.rule("known", () -> {
                    });
                    outside.add(outsideSteps());
                    checks.add(run.check("small", () -> parsed < 100, "too big"));
                    outside.add(outsideSteps());
                    return parsed;
                });

        assertThat(pipeline.run("21")).isEqualTo(21);
        assertThat(checks).containsExactly(true);
        assertThat(outside).containsExactly(true, true, true, true);
        assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED), tuple("audit", SUCCEEDED),
                tuple("known", SUCCEEDED), tuple("small", SUCCEEDED));
    }

    @Test
    @DisplayName("Throws the checked exception of a step out of it, which the run then wraps")
    void passesCheckedException() {
        IOException thrown = new IOException("Disk full");
        Pipeline<String, String> pipeline = Pipeline.<String>builder("checked")
                .options(options)
                .body((input, run) -> run.step("write", () -> {
                    if (input.isEmpty()) {
                        throw thrown;
                    }
                    return input;
                }));

        assertThat(pipeline.run("value")).isEqualTo("value");
        assertThatThrownBy(() -> pipeline.run(""))
                .isInstanceOf(PipelineException.class)
                .hasCause(thrown);
        assertThat(writer.reports().get(1).steps()).extracting(StepResult::outcome).containsExactly(FAILED);
    }

    @Test
    @DisplayName("Ends the run at the first check that does not hold by default")
    void stopsAtCheck() {
        List<String> reached = new ArrayList<>();
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("checks")
                .options(options)
                .body((input, run) -> {
                    run.check("positive", () -> input > 0, "must be positive");
                    reached.add("after check");
                    return input;
                });

        assertThatThrownBy(() -> pipeline.run(-1))
                .isInstanceOf(RejectedException.class)
                .hasMessage("checks rejected by positive: must be positive");
        assertThat(reached).isEmpty();
        assertThat(writer.single().outcome()).isEqualTo(Outcome.REJECTED);
    }

    @Test
    @DisplayName("Goes on through the rules after a rejection when the pipeline continues, until the next step")
    void continuesRules() {
        List<String> reached = new ArrayList<>();
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("rules")
                .options(options)
                .onRejection(RejectionPolicy.CONTINUE)
                .body((input, run) -> {
                    boolean positive = run.check("positive", () -> input > 0, "must be positive");
                    run.rule("even", () -> {
                        if (input % 2 != 0) {
                            throw new RejectedException("must be even");
                        }
                    });
                    reached.add("rules done, positive " + positive + ", outside " + outsideSteps());
                    run.step("persist", () -> reached.add("persisted"));
                    return input;
                });

        PipelineResult<Integer> result = pipeline.evaluate(-3);

        assertThat(reached).containsExactly("rules done, positive false, outside true");
        assertThat(outcomes(result.report())).containsExactly(
                tuple("positive", REJECTED), tuple("even", REJECTED), tuple("persist", NOT_RUN));
        assertThat(result.report().reason()).isEqualTo("must be positive; must be even");
    }

    @Test
    @DisplayName("Rejects a run whose body returns after a rule rejected its input")
    void rejectsAfterReturn() {
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("returning")
                .options(options)
                .onRejection(RejectionPolicy.CONTINUE)
                .body((input, run) -> {
                    run.check("positive", () -> input > 0, "must be positive");
                    return input;
                });

        assertThat(pipeline.evaluate(-1)).isInstanceOf(PipelineResult.Rejected.class);
        assertThat(pipeline.evaluate(1)).isInstanceOf(PipelineResult.Succeeded.class);
    }

    @Test
    @DisplayName("Fails a run outside of its steps, naming none")
    void failsOutsideSteps() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("outside")
                .options(options)
                .body((input, run) -> {
                    run.step("first", () -> input);
                    throw new IllegalStateException("Between steps");
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                failed -> assertThat(failed.step()).isNull());
        assertThat(result.report().reason()).isEqualTo("IllegalStateException: Between steps");
        assertThat(outcomes(result.report())).containsExactly(tuple("first", SUCCEEDED));
    }

    @Test
    @DisplayName("Succeeds when the body handles a step that failed, which stays reported as failed")
    void handlesFailure() {
        List<Boolean> outside = new ArrayList<>();
        Pipeline<String, String> pipeline = Pipeline.<String>builder("handled")
                .options(options)
                .body((input, run) -> {
                    try {
                        run.step("optional", () -> {
                            throw new IllegalStateException("Cache down");
                        });
                    } catch (IllegalStateException ignored) {
                        outside.add(outsideSteps());
                        run.note("cache skipped");
                    }
                    return input;
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(outside).containsExactly(true);

        assertThat(result.outcome()).isEqualTo(Outcome.SUCCEEDED);
        assertThat(result.orElseThrow()).isEqualTo("value");
        assertThat(result.report().steps()).extracting(StepResult::outcome).containsExactly(FAILED);
        assertThat(result.report().notes()).extracting(Note::message).containsExactly("cache skipped");
    }

    @Test
    @DisplayName("Fails at the step the run failed with, rather than at one whose failure the body handled before")
    void failsAtLastFailure() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("fallback")
                .options(options)
                .body((input, run) -> {
                    try {
                        run.step("cache", () -> {
                            throw new IllegalStateException("Cache down");
                        });
                    } catch (IllegalStateException ignored) {
                        run.note("cache skipped");
                    }
                    return run.step("database", () -> {
                        throw new IllegalArgumentException("Database down");
                    });
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                failed -> assertThat(failed.step()).isEqualTo("database"));
        assertThat(outcomes(result.report())).containsExactly(tuple("cache", FAILED), tuple("database", FAILED));
        assertThat(result.report().decidingPaths()).containsExactly("database");
    }

    @Test
    @DisplayName("Leaves the interruption of a step to the body catching it")
    void leavesInterruptionToBody() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("interrupted")
                .options(options)
                .body((input, run) -> {
                    try {
                        return run.step("wait", () -> {
                            throw new InterruptedException("Stopped");
                        });
                    } catch (InterruptedException interruption) {
                        return "fallback";
                    }
                });

        assertThat(pipeline.run("value")).isEqualTo("fallback");
        assertThat(Thread.interrupted()).isFalse();
    }

    @Test
    @DisplayName("Refuses a check without reason when called, rather than rejecting without one")
    void refusesCheckWithoutReason() {
        Pipeline<String, Boolean> pipeline = Pipeline.<String>builder("unexplained")
                .options(options)
                .body((input, run) -> run.check("credit", () -> false, null));

        assertThatThrownBy(() -> pipeline.run("value")).isInstanceOf(NullPointerException.class).hasMessage("reason");
    }

    @Test
    @DisplayName("Fails at the step whose exception the body wrapped in another one")
    void failsAtWrappedStep() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("wrapped")
                .options(options)
                .body((input, run) -> {
                    try {
                        return run.step("call", () -> {
                            throw new IllegalStateException("Timeout");
                        });
                    } catch (IllegalStateException error) {
                        throw new IllegalArgumentException("Call failed", error);
                    }
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                failed -> assertThat(failed.step()).isEqualTo("call"));
    }

    @Test
    @DisplayName("Rejects a run at the step whose rejection the body wrapped in another exception, throwing that one")
    void rejectsAtWrappedStep() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("wrapped")
                .options(options)
                .body((input, run) -> {
                    try {
                        run.check("credit", () -> false, "no credit");
                    } catch (RejectedException rejection) {
                        throw new IllegalArgumentException("order refused", rejection);
                    }
                    return input;
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOfSatisfying(PipelineResult.Rejected.class,
                rejected -> assertThat(rejected.reason()).isEqualTo("no credit"));
        assertThat(result.report().decidingPaths()).containsExactly("credit");
        assertThatThrownBy(result::orElseThrow)
                .isExactlyInstanceOf(IllegalArgumentException.class)
                .hasMessage("order refused");
    }

    @Test
    @DisplayName("Rejects a run at a step that another thread ran, whose rejection its future wraps")
    void rejectsAtStepOfAnotherThread() {
        Pipeline<String, Boolean> pipeline = Pipeline.<String>builder("submitted")
                .options(options)
                .body((input, run) -> {
                    try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                        return executor.submit(() -> run.check("credit", () -> false, "no credit")).get();
                    }
                });

        PipelineResult<Boolean> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
        assertThat(result.report().decidingPaths()).containsExactly("credit");
        assertThatThrownBy(result::orElseThrow)
                .isInstanceOf(RejectedException.class)
                .hasMessage("submitted rejected by credit: no credit")
                .hasCauseInstanceOf(ExecutionException.class);
    }

    @Test
    @DisplayName("Fails a run for the exception it ended with, rather than for a rejection the body handled before")
    void failsAfterHandledRejection() {
        IllegalStateException down = new IllegalStateException("Database down", new IOException("Connection reset"));
        Pipeline<Boolean, String> pipeline = Pipeline.<Boolean>builder("unrelated")
                .options(options)
                .body((withinStep, run) -> {
                    try {
                        run.check("credit", () -> false, "no credit");
                    } catch (RejectedException rejection) {
                        run.note("no credit, paid at once");
                    }
                    if (withinStep) {
                        run.step("persist", () -> {
                            throw down;
                        });
                    }
                    throw down;
                });

        PipelineResult<String> outside = pipeline.evaluate(false);
        PipelineResult<String> within = pipeline.evaluate(true);

        assertThat(List.of(outside, within)).allSatisfy(result -> {
            assertThat(result).isInstanceOf(PipelineResult.Failed.class);
            assertThat(result.report().reason()).isEqualTo("IllegalStateException: Database down");
            assertThatThrownBy(result::orElseThrow).isSameAs(down);
        });
        assertThat(outside.report().decidingPaths()).isEmpty();
        assertThat(within.report().decidingPaths()).containsExactly("persist");
    }

    @Test
    @DisplayName("Fails a run for the rejection another run wrapped, rather than for one the body handled before")
    void failsForRejectionOfAnotherRun() {
        Pipeline<String, Boolean> billing = Pipeline.<String>builder("billing")
                .options(options)
                .body((input, run) -> {
                    try {
                        return run.check("quota", () -> false, "over quota");
                    } catch (RejectedException rejection) {
                        throw new IllegalStateException("billing refused", rejection);
                    }
                });
        Pipeline<String, Boolean> intake = Pipeline.<String>builder("intake")
                .options(options)
                .body((input, run) -> {
                    try {
                        run.check("credit", () -> false, "no credit");
                    } catch (RejectedException rejection) {
                        run.note("no credit, paid at once");
                    }
                    return billing.run(input);
                });

        PipelineResult<Boolean> result = intake.evaluate("value");

        assertThat(result).isInstanceOf(PipelineResult.Failed.class);
        assertThat(result.report().reason()).isEqualTo("IllegalStateException: billing refused");
        assertThat(result.report().decidingPaths()).isEmpty();
    }

    @Test
    @DisplayName("Fails a run at the step failing with an exception that wraps the rejection of another one")
    void failsAtStepWrappingRejection() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("wrapping")
                .options(options)
                .body((input, run) -> run.step("order", () -> {
                    try {
                        run.check("credit", () -> false, "no credit");
                    } catch (RejectedException rejection) {
                        throw new IllegalArgumentException("order refused", rejection);
                    }
                    return input;
                }));

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOf(PipelineResult.Failed.class);
        assertThat(outcomes(result.report())).containsExactly(tuple("order", FAILED), tuple("credit", REJECTED));
        assertThat(result.report().decidingPaths()).containsExactly("order");
    }

    @Test
    @DisplayName("Rejects a run whose body throws a rejection outside of its steps")
    void rejectsOutsideSteps() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("refusing")
                .options(options)
                .body((input, run) -> {
                    throw new RejectedException("nothing to do");
                });

        PipelineResult<String> result = pipeline.evaluate("value");

        assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
        assertThat(result.report().reason()).isEqualTo("nothing to do");
        assertThatThrownBy(result::orElseThrow)
                .isInstanceOf(RejectedException.class)
                .hasMessage("refusing rejected: nothing to do");
    }

    @Test
    @DisplayName("Records the steps the body skips, the key it sets, and the attributes of the step running")
    void recordsDetails() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("details")
                .options(options)
                .body((input, run) -> {
                    run.key(input.length());
                    run.attribute("source", "queue");
                    run.step("lookup", () -> run.attribute("customer", "C-42").note("from cache"));
                    run.skip("alert");
                    return input;
                });

        pipeline.run("message");

        RunReport report = writer.single();
        assertThat(report.key()).isEqualTo("7");
        assertThat(report.attributes()).containsEntry("source", "queue");
        assertThat(report.steps().getFirst().attributes()).containsEntry("customer", "C-42");
        assertThat(report.steps().getFirst().notes()).extracting(Note::message).containsExactly("from cache");
        assertThat(outcomes(report)).containsExactly(tuple("lookup", SUCCEEDED), tuple("alert", SKIPPED));
    }

    @Test
    @DisplayName("Throws out of a rule or a check what fails them, recording them as failed")
    void throwsFailures() {
        Pipeline<Integer, Integer> rules = Pipeline.<Integer>builder("failing-rule")
                .options(options)
                .onRejection(RejectionPolicy.CONTINUE)
                .body((input, run) -> {
                    run.rule("broken", () -> {
                        throw new IllegalStateException("Rule down");
                    });
                    return input;
                });
        Pipeline<Integer, Integer> checks = Pipeline.<Integer>builder("failing-check")
                .options(options)
                .body((input, run) -> {
                    run.check("broken", () -> {
                        throw new IllegalStateException("Check down");
                    }, "never");
                    return input;
                });
        Pipeline<Integer, Integer> actions = Pipeline.<Integer>builder("failing-action")
                .options(options)
                .body((input, run) -> {
                    run.step("broken", () -> {
                        if (input > 0) {
                            throw new IllegalStateException("Action down");
                        }
                    });
                    return input;
                });

        assertThatThrownBy(() -> rules.run(1)).hasMessage("Rule down");
        assertThatThrownBy(() -> checks.run(1)).hasMessage("Check down");
        assertThatThrownBy(() -> actions.run(1)).hasMessage("Action down");
        assertThat(writer.reports()).extracting(report -> report.steps().getFirst().outcome())
                .containsExactly(FAILED, FAILED, FAILED);
    }

    @Test
    @DisplayName("Goes on after a check whose condition throws a rejection when the pipeline continues")
    void continuesAfterRejectingCondition() {
        List<String> reached = new ArrayList<>();
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("rejecting-condition")
                .options(options)
                .onRejection(RejectionPolicy.CONTINUE)
                .body((input, run) -> {
                    boolean known = run.check("lookup", () -> {
                        throw new RejectedException("unknown customer");
                    }, "never");
                    reached.add("checked, known " + known + ", outside " + outsideSteps());
                    run.rule("limit", () -> {
                    });
                    return input;
                });

        PipelineResult<Integer> result = pipeline.evaluate(1);

        assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
        assertThat(reached).containsExactly("checked, known false, outside true");
        assertThat(outcomes(result.report())).containsExactly(tuple("lookup", REJECTED), tuple("limit", SUCCEEDED));
        assertThat(result.report().reason()).isEqualTo("unknown customer");
    }

    @Test
    @DisplayName("Describes an exception of an anonymous class by the name of its class")
    void describesAnonymousException() {
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("anonymous")
                .options(options)
                .body((input, run) -> {
                    throw new IllegalStateException() {
                        @java.io.Serial
                        private static final long serialVersionUID = 1L;
                    };
                });

        assertThat(pipeline.evaluate(1).report().reason()).startsWith(PipelineBodyTest.class.getName() + "$");
    }

    @Test
    @DisplayName("Records a step started within another one after it, in the order they started")
    void recordsNestedSteps() {
        Pipeline<String, String> pipeline = Pipeline.<String>builder("nested")
                .options(options)
                .body((input, run) -> run.step("outer", () -> run.step("inner", () -> input)));

        pipeline.run("value");

        assertThat(writer.single().steps()).extracting(StepResult::name).containsExactly("outer", "inner");
    }

}
