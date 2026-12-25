package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.io.Serial;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.IntStream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Pipeline")
class PipelineTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    @Nested
    @DisplayName("Running")
    class Running {

        @Test
        @DisplayName("Returns the value the steps produced, each giving its own to the next")
        void returnsValue() {
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("numbers")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .map("double", value -> value * 2)
                    .build();

            assertThat(pipeline.run("21")).isEqualTo(42);
            assertThat(pipeline.name()).isEqualTo("numbers");
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(report.pipeline()).isEqualTo("numbers");
            assertThat(report.reason()).isNull();
            assertThat(report.error()).isNull();
            assertThat(report.steps())
                    .extracting(StepResult::name, StepResult::outcome)
                    .containsExactly(tuple("parse", SUCCEEDED), tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Times each step from the start of the run, and the run, with the ticker of the options")
        void timesSteps() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("timed")
                    .options(options)
                    .step("slow", value -> ticker.advanceMillis(30))
                    .step("fast", value -> ticker.advanceMillis(2))
                    .build();

            pipeline.run("input");

            RunReport report = writer.single();
            assertThat(report.steps()).extracting(StepResult::start, StepResult::duration)
                    .containsExactly(tuple(Duration.ZERO, Duration.ofMillis(30)),
                            tuple(Duration.ofMillis(30), Duration.ofMillis(2)));
            assertThat(report.duration()).isEqualTo(Duration.ofMillis(32));
        }

        @Test
        @DisplayName("Passes the value on unchanged after a step acting on it, and a rule verifying it")
        void keepsValue() {
            List<String> seen = new ArrayList<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("actions")
                    .options(options)
                    .step("record", seen::add)
                    .rule("not blank", value -> seen.add("checked " + value))
                    .build();

            assertThat(pipeline.run("value")).isEqualTo("value");
            assertThat(seen).containsExactly("value", "checked value");
        }

        @Test
        @DisplayName("Gives a null value to the next step, as a step produced it")
        void passesNull() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("nulls")
                    .options(options)
                    .map("nothing", value -> (String) null)
                    .map("describe", value -> "got " + value)
                    .build();

            assertThat(pipeline.run("value")).isEqualTo("got null");
        }

        @Test
        @DisplayName("Reads the key of the run from its input")
        void readsKey() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("keyed")
                    .options(options)
                    .key(value -> value.length())
                    .step("noop", value -> {
                    })
                    .build();

            pipeline.run("four");

            assertThat(writer.single().key()).isEqualTo("4");
        }

        @Test
        @DisplayName("Runs without key when the function reading it fails")
        void runsWithoutKey() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("unkeyed")
                    .options(options)
                    .key(value -> {
                        throw new IllegalStateException("No key");
                    })
                    .step("noop", value -> {
                    })
                    .build();

            assertThat(pipeline.run("value")).isEqualTo("value");
            assertThat(writer.single().key()).isNull();
            assertThat(writer.single().outcome()).isEqualTo(Outcome.SUCCEEDED);
        }

        @Test
        @DisplayName("Runs without key when the text of the one given overflows the stack")
        void runsWithoutEndlessKey() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("unkeyed")
                    .options(options)
                    .key(value -> new Endless())
                    .body((input, run) -> {
                        run.key(new Endless());
                        return input;
                    });

            assertThat(pipeline.run("value")).isEqualTo("value");
            assertThat(writer.single().key()).isNull();
        }

        @Test
        @DisplayName("Records a run per input, the pipeline being reusable")
        void recordsEachRun() {
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("reused")
                    .options(options)
                    .key(value -> value)
                    .map("parse", Integer::parseInt)
                    .build();

            assertThat(pipeline.run("1")).isEqualTo(1);
            assertThatThrownBy(() -> pipeline.run("one")).isInstanceOf(NumberFormatException.class);
            assertThat(pipeline.run("2")).isEqualTo(2);

            assertThat(writer.reports()).extracting(RunReport::key, RunReport::outcome).containsExactly(
                    tuple("1", Outcome.SUCCEEDED), tuple("one", Outcome.FAILED), tuple("2", Outcome.SUCCEEDED));
            assertThat(writer.reports()).allSatisfy(report -> assertThat(report.steps()).hasSize(1));
        }

        @Test
        @DisplayName("Runs on several threads at once, each run recording its own steps")
        void runsConcurrently() throws Exception {
            int runs = 8;
            CyclicBarrier together = new CyclicBarrier(runs);
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("shared")
                    .options(options)
                    .key(String::valueOf)
                    .map("double", value -> {
                        StepContext.current().attribute("input", value);
                        together.await(10, TimeUnit.SECONDS);
                        return value * 2;
                    })
                    .check("even", value -> value % 2 == 0, "odd")
                    .build();
            ExecutorService executor = Executors.newFixedThreadPool(runs);
            try {
                List<Future<Integer>> results = IntStream.range(0, runs)
                        .mapToObj(input -> executor.submit(() -> pipeline.run(input)))
                        .toList();
                for (int input = 0; input < runs; input++) {
                    assertThat(results.get(input).get(10, TimeUnit.SECONDS)).isEqualTo(input * 2);
                }
            } finally {
                executor.shutdownNow();
            }

            assertThat(writer.reports()).hasSize(runs).allSatisfy(report -> {
                assertThat(outcomes(report)).containsExactly(tuple("double", SUCCEEDED), tuple("even", SUCCEEDED));
                assertThat(report.steps().getFirst().attributes())
                        .containsOnly(entry("input", Integer.valueOf(report.key())));
            });
        }

    }

    @Nested
    @DisplayName("Rejections")
    class Rejections {

        final Pipeline<String, Integer> pipeline = Pipeline.<String>builder("orders")
                .options(options)
                .key(value -> "ORD-" + value)
                .map("parse", Integer::parseInt)
                .check("validate", amount -> amount > 0, "amount must be positive")
                .map("double", amount -> amount * 2)
                .step("persist", amount -> {
                })
                .build();

        @Test
        @DisplayName("Rejects the input of a check that does not hold, the next steps not running")
        void rejectsCheck() {
            PipelineResult<Integer> result = pipeline.evaluate("-5");

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            PipelineResult.Rejected<Integer> rejected = (PipelineResult.Rejected<Integer>) result;
            assertThat(rejected.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(rejected.reason()).isEqualTo("amount must be positive");
            assertThat(rejected.rejections()).extracting(StepResult::name).containsExactly("validate");
            assertThat(outcomes(rejected.report())).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED),
                    tuple("double", NOT_RUN), tuple("persist", NOT_RUN));
            assertThat(rejected.report().error()).isNull();
        }

        @Test
        @DisplayName("Throws a rejection naming the run, its step and its reason when run")
        void throwsRejection() {
            assertThatThrownBy(() -> pipeline.run("-5"))
                    .isExactlyInstanceOf(RejectedException.class)
                    .hasMessage("orders [ORD--5] rejected by validate: amount must be positive")
                    .hasNoCause()
                    .satisfies(error -> {
                        RejectedException rejection = (RejectedException) error;
                        assertThat(rejection.reason()).isEqualTo("amount must be positive");
                        assertThat(rejection.report()).isEqualTo(writer.single());
                    });
        }

        @Test
        @DisplayName("Computes the reason of a check from the value it refused")
        void computesReason() {
            Pipeline<Integer, Integer> computed = Pipeline.<Integer>builder("computed")
                    .options(options)
                    .check("positive", amount -> amount > 0, amount -> amount + " is not positive")
                    .build();

            assertThat(computed.evaluate(-3).report().reason()).isEqualTo("-3 is not positive");
        }

        @Test
        @DisplayName("Rejects the input of a rule throwing a rejection, which the exception of the run carries")
        void rejectsRule() {
            RejectedException thrown = new RejectedException("customer is blocked");
            Pipeline<String, String> blocking = Pipeline.<String>builder("blocking")
                    .options(options)
                    .rule("customer", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> blocking.run("value"))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("blocking rejected by customer: customer is blocked")
                    .hasCause(thrown);
            StepResult step = writer.single().steps().getFirst();
            assertThat(step.outcome()).isEqualTo(REJECTED);
            assertThat(step.reason()).isEqualTo("customer is blocked");
            assertThat(step.error()).isSameAs(thrown);
        }

        @Test
        @DisplayName("Rejects the input of a step throwing an exception of the application given to rejectOn")
        void rejectsOnApplicationException() {
            ValidationException thrown = new ValidationException("unknown currency");
            Pipeline<String, String> validating = Pipeline.<String>builder("validating")
                    .options(options.toBuilder().rejectOn(ValidationException.class).build())
                    .step("currency", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> validating.run("value")).isSameAs(thrown);
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(report.reason()).isEqualTo("unknown currency");
        }

        @Test
        @DisplayName("Rejects the input of a step throwing an exception meeting a condition given to rejectOn")
        void rejectsOnCondition() {
            Pipeline<String, String> lookup = Pipeline.<String>builder("conditional")
                    .options(options.toBuilder()
                            .rejectOn(error -> error instanceof IllegalStateException
                                    && error.getMessage().startsWith("customer"))
                            .build())
                    .step("lookup", value -> {
                        throw new IllegalStateException(value);
                    })
                    .build();

            assertThat(lookup.evaluate("customer blocked").outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(lookup.evaluate("database down").outcome()).isEqualTo(Outcome.FAILED);
            assertThat(writer.reports().getFirst().reason()).isEqualTo("customer blocked");
        }

        @Test
        @DisplayName("Wraps a checked exception of the application rejecting the input in the rejection it throws")
        void wrapsCheckedRejection() {
            CheckedValidationException thrown = new CheckedValidationException("unknown country");
            Pipeline<String, String> validating = Pipeline.<String>builder("checked")
                    .options(options.toBuilder().rejectOn(CheckedValidationException.class).build())
                    .rule("country", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> validating.run("value"))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("checked rejected by country: unknown country")
                    .hasCause(thrown);
        }

    }

    @Nested
    @DisplayName("Failures")
    class Failures {

        @Test
        @DisplayName("Throws the unchecked exception a step failed with, unchanged")
        void throwsUnchecked() {
            IllegalStateException thrown = new IllegalStateException("Database down");
            Pipeline<String, String> failing = Pipeline.<String>builder("failing")
                    .options(options)
                    .step("persist", value -> {
                        throw thrown;
                    })
                    .step("notify", value -> {
                    })
                    .build();

            assertThatThrownBy(() -> failing.run("value")).isSameAs(thrown);
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(report.reason()).isEqualTo("IllegalStateException: Database down");
            assertThat(report.error()).isSameAs(thrown);
            assertThat(outcomes(report)).containsExactly(tuple("persist", FAILED), tuple("notify", NOT_RUN));
        }

        @Test
        @DisplayName("Gives the step a run failed at, and the exception it failed with")
        void evaluatesFailure() {
            IllegalStateException thrown = new IllegalStateException("Database down");
            Pipeline<String, String> failing = Pipeline.<String>builder("failing")
                    .options(options)
                    .step("persist", value -> {
                        throw thrown;
                    })
                    .build();

            PipelineResult<String> result = failing.evaluate("value");

            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class, failed -> {
                assertThat(failed.error()).isSameAs(thrown);
                assertThat(failed.step()).isEqualTo("persist");
            });
        }

        @Test
        @DisplayName("Wraps a checked exception a step failed with in a pipeline exception")
        void wrapsChecked() {
            IOException thrown = new IOException("Disk full");
            Pipeline<String, String> failing = Pipeline.<String>builder("writing")
                    .options(options)
                    .step("write", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> failing.run("value"))
                    .isExactlyInstanceOf(PipelineException.class)
                    .hasMessage("writing failed at write: IOException: Disk full")
                    .hasCause(thrown)
                    .satisfies(error -> assertThat(((PipelineException) error).report()).isEqualTo(writer.single()));
        }

        @Test
        @DisplayName("Throws an error a step failed with, unchanged")
        void throwsError() {
            AssertionError thrown = new AssertionError("Broken invariant");
            Pipeline<String, String> failing = Pipeline.<String>builder("asserting")
                    .options(options)
                    .step("assert", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> failing.run("value")).isSameAs(thrown);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
        }

        @Test
        @DisplayName("Fails with an exception whose message cannot be read, described by its type")
        void describesEndlessException() {
            EndlessException thrown = new EndlessException();
            Pipeline<String, String> failing = Pipeline.<String>builder("endless")
                    .options(options)
                    .step("persist", value -> {
                        throw thrown;
                    })
                    .build();

            assertThat(failing.evaluate("value").report().error()).isSameAs(thrown);
            assertThat(outcomes(writer.single())).containsExactly(tuple("persist", FAILED));
            assertThat(writer.single().reason()).isEqualTo("EndlessException");
        }

        @Test
        @DisplayName("Rejects with an exception whose reason cannot be read, described by its type and its message")
        void describesUnreadableRejection() {
            Pipeline<String, String> rejecting = Pipeline.<String>builder("unreadable")
                    .options(options)
                    .step("open", value -> {
                        throw new UnreadableRejection("closed");
                    })
                    .build();

            assertThat(rejecting.evaluate("value").report().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(writer.single().reason()).isEqualTo("UnreadableRejection: closed");
        }

        @Test
        @DisplayName("Rethrows an error the JVM cannot recover from out of evaluate, once the summary is written")
        void rethrowsFatal() {
            OutOfMemoryError thrown = new OutOfMemoryError("Simulated");
            Pipeline<String, String> failing = Pipeline.<String>builder("fatal")
                    .options(options)
                    .step("allocate", value -> {
                        throw thrown;
                    })
                    .build();

            assertThatThrownBy(() -> failing.evaluate("value")).isSameAs(thrown);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
        }

        @Test
        @DisplayName("Keeps the interruption of the thread when a step is interrupted, once the summary is written")
        void keepsInterruption() {
            AtomicBoolean interruptedWriting = new AtomicBoolean();
            Pipeline<String, String> interrupted = Pipeline.<String>builder("interrupted")
                    .options(PipelineOptions.builder()
                            .summaryWriter(report -> interruptedWriting.set(Thread.currentThread().isInterrupted()))
                            .build())
                    .step("wait", value -> {
                        throw new InterruptedException("Stopped");
                    })
                    .build();
            try {
                assertThatThrownBy(() -> interrupted.run("value"))
                        .isInstanceOf(PipelineException.class)
                        .hasCauseInstanceOf(InterruptedException.class);
                assertThat(Thread.currentThread().isInterrupted()).isTrue();
                assertThat(interruptedWriting).isFalse();
            } finally {
                Thread.interrupted();
            }
        }

    }

    @Nested
    @DisplayName("Conditions")
    class Conditions {

        @Test
        @DisplayName("Skips a step whose condition does not hold, and runs it when it holds")
        void skipsStep() {
            List<Integer> alerted = new ArrayList<>();
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("alerts")
                    .options(options)
                    .step("alert", alerted::add).when(amount -> amount > 100)
                    .build();

            pipeline.run(50);
            pipeline.run(500);

            assertThat(alerted).containsExactly(500);
            assertThat(writer.reports()).extracting(report -> report.steps().getFirst().outcome())
                    .containsExactly(SKIPPED, SUCCEEDED);
        }

        @Test
        @DisplayName("Requires both conditions to hold when called twice")
        void combinesConditions() {
            List<Integer> alerted = new ArrayList<>();
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("alerts")
                    .options(options)
                    .step("alert", alerted::add)
                    .when(amount -> amount > 100)
                    .when(amount -> amount % 2 == 0)
                    .build();

            pipeline.run(501);
            pipeline.run(500);

            assertThat(alerted).containsExactly(500);
        }

        @Test
        @DisplayName("Conditions every rule the previous call declared")
        void conditionsRules() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("rules")
                    .options(options)
                    .rules(List.of("first", "second"), name -> name, (rule, value) -> {
                    })
                    .when(value -> false)
                    .build();

            pipeline.run(1);

            assertThat(outcomes(writer.single())).containsExactly(tuple("first", SKIPPED), tuple("second", SKIPPED));
        }

        @Test
        @DisplayName("Accepts a condition on an empty list of rules, having none to skip")
        void conditionsNoRules() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("no-rules")
                    .options(options)
                    .rules(List.<String>of(), name -> name, (rule, value) -> {
                    })
                    .when(value -> false)
                    .build();

            assertThat(pipeline.run(1)).isEqualTo(1);
            assertThat(writer.single().steps()).isEmpty();
        }

        @Test
        @DisplayName("Fails the step whose condition throws, and goes on past a rule whose condition rejects")
        void failsCondition() {
            Pipeline<Integer, Integer> failing = Pipeline.<Integer>builder("conditions")
                    .options(options)
                    .step("alert", value -> {
                    })
                    .when(value -> {
                        throw new IllegalStateException("No threshold");
                    })
                    .build();
            Pipeline<Integer, Integer> rejecting = Pipeline.<Integer>builder("rejecting")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .rule("known", value -> {
                    })
                    .when(value -> {
                        throw new RejectedException("unknown");
                    })
                    .check("positive", value -> value > 0, "must be positive")
                    .build();

            assertThatIllegalStateException().isThrownBy(() -> failing.run(1)).withMessage("No threshold");
            assertThat(outcomes(writer.reports().getFirst())).containsExactly(tuple("alert", FAILED));
            assertThat(outcomes(rejecting.evaluate(1).report()))
                    .containsExactly(tuple("known", REJECTED), tuple("positive", SUCCEEDED));
        }

        @Test
        @DisplayName("Refuses a condition on a step producing the value of the next ones")
        void refusesConditionOnMap() {
            Pipeline.Builder<String, Integer> builder = Pipeline.<String>builder("map")
                    .map("parse", Integer::parseInt);

            assertThatIllegalStateException()
                    .isThrownBy(() -> builder.when(value -> true))
                    .withMessageContaining("parse");
        }

        @Test
        @DisplayName("Refuses a condition without a step before it")
        void refusesConditionWithoutStep() {
            Pipeline.Builder<String, String> builder = Pipeline.<String>builder("empty");

            assertThatIllegalStateException().isThrownBy(() -> builder.when(value -> true));
        }

    }

    @Nested
    @DisplayName("Rejection policy")
    class Policy {

        final List<String> persisted = new ArrayList<>();

        final Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("validation")
                .options(options)
                .onRejection(RejectionPolicy.CONTINUE)
                .check("positive", value -> value > 0, "must be positive")
                .rule("even", value -> {
                    if (value % 2 != 0) {
                        throw new RejectedException("must be even");
                    }
                })
                .check("small", value -> value < 100, "must be small")
                .step("persist", value -> persisted.add(String.valueOf(value)))
                .check("late", value -> true, "never")
                .build();

        @Test
        @DisplayName("Runs the rules following a rejection, then stops at the next step that is not a rule")
        void continuesRules() {
            PipelineResult<Integer> result = pipeline.evaluate(-101);

            assertThat(outcomes(result.report())).containsExactly(
                    tuple("positive", REJECTED), tuple("even", REJECTED), tuple("small", SUCCEEDED),
                    tuple("persist", NOT_RUN), tuple("late", NOT_RUN));
            assertThat(result.report().reason()).isEqualTo("must be positive; must be even");
            assertThat(persisted).isEmpty();
        }

        @Test
        @DisplayName("Throws a rejection with every reason when run, caused by the rejection a rule threw")
        void throwsEveryReason() {
            assertThatThrownBy(() -> pipeline.run(-101))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("validation rejected by positive, even: must be positive; must be even")
                    .cause()
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("must be even");
        }

        @Test
        @DisplayName("Stops at once when a step that is not a rule rejects the input, running no rule after it")
        void stopsAtRejectingStep() {
            Pipeline<Integer, Integer> reservation = Pipeline.<Integer>builder("reservation")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .step("reserve", value -> {
                        throw new RejectedException("out of stock");
                    })
                    .check("positive", value -> value > 0, "must be positive")
                    .build();

            PipelineResult<Integer> result = reservation.evaluate(-1);

            assertThat(outcomes(result.report()))
                    .containsExactly(tuple("reserve", REJECTED), tuple("positive", NOT_RUN));
            assertThat(result.report().reason()).isEqualTo("out of stock");
        }

        @Test
        @DisplayName("Reports every rejection of a pipeline made of rules only")
        void reportsRulesOnly() {
            Pipeline<Integer, Integer> rules = Pipeline.<Integer>builder("rules")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .rules(List.of(2, 3, 5), divisor -> "divisible by " + divisor, (divisor, value) -> {
                        if (value % divisor != 0) {
                            throw new RejectedException("not divisible by " + divisor);
                        }
                    })
                    .build();

            PipelineResult<Integer> result = rules.evaluate(9);

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(outcomes(result.report())).containsExactly(
                    tuple("divisible by 2", REJECTED), tuple("divisible by 3", SUCCEEDED),
                    tuple("divisible by 5", REJECTED));
        }

        @Test
        @DisplayName("Runs every step when nothing is rejected")
        void runsEverything() {
            assertThat(pipeline.run(42)).isEqualTo(42);
            assertThat(persisted).containsExactly("42");
        }

    }

    @Nested
    @DisplayName("Step context")
    class Context {

        @Test
        @DisplayName("Records the attributes and notes a step gives the context running it")
        void recordsAttributes() {
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("context")
                    .options(options)
                    .map("parse", value -> {
                        StepContext.current().attribute("length", value.length()).note("parsed {}", value);
                        return Integer.parseInt(value);
                    })
                    .step("record", value -> StepContext.current().attribute("name", StepContext.current().name()))
                    .rule("verify", value -> StepContext.current().attribute("verified", true))
                    .build();

            pipeline.run("42");

            List<StepResult> steps = writer.single().steps();
            assertThat(steps.get(0).attributes()).containsEntry("length", 2);
            assertThat(steps.get(0).notes()).extracting(Note::message).containsExactly("parsed 42");
            assertThat(steps.get(1).attributes()).containsEntry("name", "record");
            assertThat(steps.get(2).attributes()).containsEntry("verified", true);
        }

        @Test
        @DisplayName("Takes a null array of note arguments for one null argument, rather than failing the step")
        void notesNullArray() {
            Object[] tags = null;
            Pipeline<String, String> pipeline = Pipeline.<String>builder("tags")
                    .options(options)
                    .step("tag", value -> StepContext.current().note("tags {}", tags))
                    .build();

            pipeline.run("value");

            assertThat(writer.single().steps().getFirst().notes()).extracting(Note::message)
                    .containsExactly("tags null");
        }

        @Test
        @DisplayName("Gives the step running on the thread to the code it calls")
        void givesCurrentStep() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("current")
                    .options(options)
                    .step("lookup", value -> StepContext.current().attribute("customer", "C-42"))
                    .build();

            pipeline.run("value");

            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("customer", "C-42");
        }

        @Test
        @DisplayName("Gives a context ignoring what it is given outside of a step")
        void ignoresOutsideStep() {
            StepContext context = StepContext.current();

            assertThat(context.name()).isEmpty();
            assertThat(context.attribute("key", "value").note("ignored")).isSameAs(context);
        }

    }

    @Nested
    @DisplayName("Builder")
    class Builder {

        @Test
        @DisplayName("Leaves a builder kept aside unchanged by the steps added after it")
        void isImmutable() {
            Pipeline.Builder<String, String> base = Pipeline.<String>builder("base").options(options);
            Pipeline.Builder<String, String> extended = base.step("extra", value -> {
            });

            base.build().run("value");
            extended.build().run("value");

            assertThat(writer.reports()).extracting(report -> report.steps().size()).containsExactly(0, 1);
        }

        @Test
        @DisplayName("Refuses a blank name for the pipeline or a step")
        void refusesBlankNames() {
            assertThatIllegalArgumentException().isThrownBy(() -> Pipeline.builder(" "));
            assertThatIllegalArgumentException().isThrownBy(() -> Pipeline.<String>builder("named")
                    .step("", value -> {
                    }));
        }

        @Test
        @DisplayName("Refuses a body once steps are declared")
        void refusesBodyAfterSteps() {
            Pipeline.Builder<String, String> builder = Pipeline.<String>builder("mixed")
                    .step("first", value -> {
                    });

            assertThatIllegalStateException().isThrownBy(() -> builder.body((input, run) -> input));
        }

    }

    static final class UnreadableRejection extends RejectedException {

        @Serial
        private static final long serialVersionUID = 1L;

        UnreadableRejection(String message) {
            super(message);
        }

        @Override
        public String reason() {
            throw new IllegalStateException("No reason");
        }

    }

    static final class ValidationException extends RuntimeException {

        @Serial
        private static final long serialVersionUID = 1L;

        ValidationException(String message) {
            super(message);
        }

    }

    static final class CheckedValidationException extends Exception {

        @Serial
        private static final long serialVersionUID = 1L;

        CheckedValidationException(String message) {
            super(message);
        }

    }

}
