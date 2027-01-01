package com.chavaillaz.pipeline.mutiny;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import io.smallrye.mutiny.CompositeException;
import io.smallrye.mutiny.Context;
import io.smallrye.mutiny.Multi;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Mutiny pipeline")
class MutinyPipelineTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final MutinyPipeline<String, Integer> intake = MutinyPipeline.<String>builder("intake")
            .options(options)
            .map("parse", Integer::parseInt)
            .check("positive", value -> value > 0, "must be positive")
            .flatMap("double", value -> Uni.createFrom().item(value * 2))
            .step("persist", value -> Uni.createFrom().voidItem())
            .build();

    static <T> UniAssertSubscriber<T> subscribe(Uni<T> uni) {
        return uni.subscribe().withSubscriber(UniAssertSubscriber.create());
    }

    @Nested
    @DisplayName("Declared steps")
    class Declared {

        @Test
        @DisplayName("Emits the value the steps produced")
        void emitsValue() {
            subscribe(intake.run("21")).awaitItem().assertItem(42);

            assertThat(intake.name()).isEqualTo("intake");
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", SUCCEEDED), tuple("double", SUCCEEDED), tuple("persist", SUCCEEDED));
        }

        @Test
        @DisplayName("Times each step from the start of the run, with the ticker of the options")
        void timesSteps() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("timed")
                    .options(options)
                    .flatMap("slow", value -> Uni.createFrom().item(() -> {
                        ticker.advanceMillis(30);
                        return value;
                    }))
                    .flatMap("fast", value -> Uni.createFrom().item(() -> {
                        ticker.advanceMillis(2);
                        return value;
                    }))
                    .build();

            subscribe(pipeline.run("value")).awaitItem().assertItem("value");

            assertThat(writer.single().steps()).extracting(StepResult::start, StepResult::duration)
                    .containsExactly(tuple(Duration.ZERO, Duration.ofMillis(30)),
                            tuple(Duration.ofMillis(30), Duration.ofMillis(2)));
        }

        @Test
        @DisplayName("Leaves the conditions and the code after the run out of the steps before them")
        void leavesStepsBehind() {
            AtomicReference<String> inCondition = new AtomicReference<>();
            MutinyPipeline<String, Integer> pipeline = MutinyPipeline.<String>builder("behind")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("audit", value -> Uni.createFrom().voidItem())
                    .when(value -> {
                        inCondition.set(StepContext.current().name());
                        return true;
                    })
                    .build();

            subscribe(pipeline.run("21").onItem().transform(value -> StepContext.current().name()))
                    .awaitItem()
                    .assertItem("");
            assertThat(inCondition).hasValue("");
        }

        @Test
        @DisplayName("Fails with a rejection naming the step of a check that does not hold")
        void rejectsCheck() {
            subscribe(intake.run("-1")).awaitFailure()
                    .assertFailedWith(RejectedException.class, "intake rejected by positive: must be positive");

            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", REJECTED), tuple("double", NOT_RUN), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Emits how each run ended without failing, a stream going on after a rejection")
        void evaluatesStream() {
            List<Outcome> outcomes = Multi.createFrom().items("1", "-1", "x", "2")
                    .onItem().transformToUniAndConcatenate(intake::evaluate)
                    .map(PipelineResult::outcome)
                    .collect().asList()
                    .await().indefinitely();

            assertThat(outcomes).containsExactly(Outcome.SUCCEEDED, Outcome.REJECTED, Outcome.FAILED,
                    Outcome.SUCCEEDED);
        }

        @Test
        @DisplayName("Fails with the exception a step failed with, unchanged, even checked")
        void failsUnchanged() {
            IOException thrown = new IOException("Disk full");
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("io")
                    .options(options)
                    .flatMap("write", value -> Uni.createFrom().<String>failure(thrown))
                    .build();

            subscribe(pipeline.run("id")).awaitFailure(error -> assertThat(error).isSameAs(thrown));
            assertThat(outcomes(writer.single())).containsExactly(tuple("write", FAILED));
        }

        @Test
        @DisplayName("Awaits the item of a step, the value passing on unchanged, and skips one whose condition fails")
        void awaitsAndSkips() {
            AtomicBoolean saved = new AtomicBoolean();
            MutinyPipeline<Integer, Integer> pipeline = MutinyPipeline.<Integer>builder("save")
                    .options(options)
                    .step("save", value -> Uni.createFrom().item(() -> {
                        saved.set(true);
                        return "saved";
                    }))
                    .step("alert", value -> Uni.createFrom().voidItem()).when(value -> value > 100)
                    .build();

            subscribe(pipeline.run(5)).awaitItem().assertItem(5);
            assertThat(saved).isTrue();
            assertThat(outcomes(writer.single())).containsExactly(tuple("save", SUCCEEDED), tuple("alert", SKIPPED));
        }

        @Test
        @DisplayName("Writes the summary of a cancelled run, naming the step it was running")
        void summarizesCancellation() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("slow")
                    .options(options)
                    .flatMap("wait", value -> Uni.createFrom().<String>nothing())
                    .build();

            subscribe(pipeline.run("value")).awaitSubscription().cancel();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(tuple("wait", CANCELLED));
        }

        @Test
        @DisplayName("Starts no step once its run is cancelled, nor tests its condition, the step before ending late")
        void cancelsRun() {
            CompletableFuture<String> lookup = new CompletableFuture<>();
            AtomicBoolean persisted = new AtomicBoolean();
            AtomicBoolean tested = new AtomicBoolean();
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("slow")
                    .options(options.toBuilder().summaryWriter(report -> {
                        writer.write(report);
                        // Ends the step as its run is cancelled, as an item on its way from another thread does
                        lookup.complete("found");
                    }).build())
                    .flatMap("lookup", value -> Uni.createFrom().completionStage(lookup))
                    .step("persist", value -> Uni.createFrom().item(() -> {
                        persisted.set(true);
                        return "persisted";
                    }))
                    .when(value -> {
                        tested.set(true);
                        return true;
                    })
                    .build();

            subscribe(pipeline.evaluate("value")).awaitSubscription().cancel();

            assertThat(persisted).isFalse();
            assertThat(tested).isFalse();
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(tuple("lookup", CANCELLED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Runs the rules following a rejection when the pipeline continues after one")
        void continuesRules() {
            MutinyPipeline<Integer, Integer> pipeline = MutinyPipeline.<Integer>builder("rules")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .check("positive", value -> value > 0, value -> value + " is not positive")
                    .rules(List.of(2, 3), divisor -> "divisible by " + divisor, (divisor, value) ->
                            value % divisor == 0
                                    ? Uni.createFrom().voidItem()
                                    : Uni.createFrom().failure(new RejectedException("not " + divisor)))
                    .rule("contextual", value -> Uni.createFrom().voidItem())
                    .step("persist", value -> Uni.createFrom().voidItem())
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate(-3).await().indefinitely();

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(outcomes(result.report())).containsExactly(tuple("positive", REJECTED),
                    tuple("divisible by 2", REJECTED), tuple("divisible by 3", SUCCEEDED),
                    tuple("contextual", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(result.report().reason()).isEqualTo("-3 is not positive; not 2");
        }

        @Test
        @DisplayName("Runs thousands of steps completing at once without running out of stack")
        void runsManySteps() {
            MutinyPipeline<Integer, Integer> pipeline = MutinyPipeline.<Integer>builder("catalog")
                    .options(options)
                    .rules(IntStream.range(0, 10_000).boxed().toList(), rule -> "rule " + rule,
                            (rule, value) -> Uni.createFrom().voidItem())
                    .map("double", value -> value * 2)
                    .build();

            assertThat(pipeline.run(21).await().indefinitely()).isEqualTo(42);
            assertThat(writer.single().steps()).hasSize(10_001);
        }

        @Test
        @DisplayName("Gives the next steps the null item a step produced")
        void passesNull() {
            AtomicReference<String> given = new AtomicReference<>("none");
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("lookup")
                    .options(options)
                    .flatMap("find", value -> Uni.createFrom().<String>nullItem())
                    .step("persist", value -> {
                        given.set(value);
                        return Uni.createFrom().voidItem();
                    })
                    .build();

            assertThat(pipeline.run("c-42").await().indefinitely()).isNull();
            assertThat(given).hasNullValue();
        }

        @Test
        @DisplayName("Records the attributes given from the callbacks of a publisher to the context its function captured")
        void recordsAttributes() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("attributes")
                    .options(options)
                    .flatMap("lookup", value -> {
                        StepContext step = StepContext.current();
                        return Uni.createFrom().item(value).invoke(found -> step.attribute("customer", found));
                    })
                    .map("upper", value -> value.toUpperCase(Locale.ROOT))
                    .build();

            subscribe(pipeline.run("c-42")).awaitItem().assertItem("C-42");
            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("customer", "c-42");
        }

        @Test
        @DisplayName("Fails the step whose condition throws, and goes on past a rule whose condition rejects")
        void failsCondition() {
            MutinyPipeline<Integer, Integer> failing = MutinyPipeline.<Integer>builder("conditions")
                    .options(options)
                    .step("alert", value -> Uni.createFrom().voidItem())
                    .when(value -> {
                        throw new IllegalStateException("No threshold");
                    })
                    .build();
            MutinyPipeline<Integer, Integer> rejecting = MutinyPipeline.<Integer>builder("rejecting")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .rule("known", value -> Uni.createFrom().voidItem())
                    .when(value -> {
                        throw new RejectedException("unknown");
                    })
                    .check("positive", value -> value > 0, "must be positive")
                    .build();

            subscribe(failing.run(5)).awaitFailure().assertFailedWith(IllegalStateException.class, "No threshold");
            assertThat(outcomes(writer.reports().getFirst())).containsExactly(tuple("alert", FAILED));
            assertThat(outcomes(rejecting.evaluate(5).await().indefinitely().report()))
                    .containsExactly(tuple("known", REJECTED), tuple("positive", SUCCEEDED));
        }

        @Test
        @DisplayName("Puts the name and key of the run in MDC for its conditions, and removes them even when one throws")
        void putsFieldsDuringConditions() {
            List<Map<String, String>> fields = new ArrayList<>();
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("intake")
                    .options(options)
                    .key(value -> "ORD-" + value)
                    .step("lookup", value -> Uni.createFrom().voidItem())
                    .when(value -> fields.add(MDC.getCopyOfContextMap()))
                    .step("alert", value -> Uni.createFrom().voidItem())
                    .when(value -> {
                        fields.add(MDC.getCopyOfContextMap());
                        throw new IllegalStateException("No threshold");
                    })
                    .build();

            subscribe(pipeline.run("4")).awaitFailure().assertFailedWith(IllegalStateException.class, "No threshold");

            assertThat(fields).hasSize(2).allSatisfy(seen -> assertThat(seen)
                    .containsOnly(entry("pipeline.name", "intake"), entry("pipeline.key", "ORD-4")));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Records an error the JVM cannot recover from as a failure, as Mutiny does")
        void recordsFatalError() {
            MutinyPipeline<String, String> step = MutinyPipeline.<String>builder("step")
                    .options(options)
                    .step("deep", value -> {
                        throw new StackOverflowError("Too deep");
                    })
                    .build();
            MutinyPipeline<String, String> condition = MutinyPipeline.<String>builder("condition")
                    .options(options)
                    .step("alert", value -> Uni.createFrom().voidItem())
                    .when(value -> {
                        throw new StackOverflowError("No threshold");
                    })
                    .build();
            MutinyPipeline<String, String> body = MutinyPipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> {
                        throw new StackOverflowError("No chain");
                    });

            subscribe(step.run("value")).awaitFailure().assertFailedWith(StackOverflowError.class, "Too deep");
            subscribe(condition.run("value")).awaitFailure().assertFailedWith(StackOverflowError.class, "No threshold");
            subscribe(body.run("value")).awaitFailure().assertFailedWith(StackOverflowError.class, "No chain");

            assertThat(writer.reports()).extracting(RunReport::outcome)
                    .containsExactly(Outcome.FAILED, Outcome.FAILED, Outcome.FAILED);
            assertThat(outcomes(writer.reports().get(0))).containsExactly(tuple("deep", FAILED));
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("alert", FAILED));
        }

        @Test
        @DisplayName("Leaves the key of another run out of MDC, such as of one calling it from a step")
        void leavesOtherKeyOut() {
            AtomicReference<Map<String, String>> fields = new AtomicReference<>();
            MutinyPipeline<String, String> lookup = MutinyPipeline.<String>builder("lookup")
                    .options(options)
                    .flatMap("find", value -> Uni.createFrom().item(() -> {
                        fields.set(MDC.getCopyOfContextMap());
                        return value;
                    }))
                    .build();
            Pipeline<String, String> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .key(value -> "ORD-" + value)
                    .step("enrich", value -> lookup.run(value).await().indefinitely())
                    .build();

            intake.run("4");

            assertThat(fields.get()).containsOnly(entry("pipeline.name", "lookup"), entry("pipeline.step", "find"));
        }

        @Test
        @DisplayName("Refuses a condition on a step producing the value of the next ones")
        void refusesConditionOnMap() {
            MutinyPipeline.Builder<String, Integer> builder = MutinyPipeline.<String>builder("map")
                    .map("parse", Integer::parseInt);

            assertThatIllegalStateException().isThrownBy(() -> builder.when(value -> true));
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Ends a step as cancelled when its subscription is, the run going on")
        void endsCancelledStep() {
            MutinyPipeline<String, Integer> pipeline = MutinyPipeline.<String>builder("race")
                    .options(options)
                    .body((input, run) -> Uni.combine().any().of(List.of(
                                    Uni.createFrom().<Integer>nothing().plug(run.step("slow")),
                                    Uni.createFrom().item(1).plug(run.step("fast"))))
                            .invoke(value -> ticker.advanceMillis(5)));

            subscribe(pipeline.run("value")).awaitItem().assertItem(1);
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(outcomes(report)).containsExactly(tuple("slow", CANCELLED), tuple("fast", SUCCEEDED));
            assertThat(step(report, "slow").duration()).isZero();
        }

        @Test
        @DisplayName("Runs a compensation subscribed once its run is cancelled, missing from the summary")
        void runsCompensation() {
            AtomicBoolean released = new AtomicBoolean();
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("reservation")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().<String>nothing().plug(run.step("reserve"))
                            .onCancellation().invoke(() -> Uni.createFrom().item(() -> released.getAndSet(true))
                                    .plug(run.step("release"))
                                    .subscribe().with(item -> { })));

            subscribe(pipeline.run("value")).awaitSubscription().cancel();

            assertThat(released).isTrue();
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", CANCELLED));
        }

        @Test
        @DisplayName("Leaves the code after a step out of it, even when the step emits at once")
        void leavesStepAfterItem() {
            AtomicReference<String> inside = new AtomicReference<>();
            AtomicReference<String> after = new AtomicReference<>();
            AtomicReference<String> field = new AtomicReference<>("unset");
            MutinyPipeline<String, Integer> pipeline = MutinyPipeline.<String>builder("after")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().item(() -> {
                                inside.set(StepContext.current().name());
                                return Integer.parseInt(input);
                            })
                            .plug(run.step("parse"))
                            .onItem().transform(value -> {
                                after.set(StepContext.current().name());
                                field.set(MDC.get("pipeline.step"));
                                run.attribute("parsed", value);
                                return value;
                            }));

            subscribe(pipeline.run("21")).awaitItem().assertItem(21);
            assertThat(inside).hasValue("parse");
            assertThat(after).hasValue("");
            assertThat(field.get()).isNull();
            assertThat(writer.single().attributes()).containsEntry("parsed", 21);
        }

        @Test
        @DisplayName("Passes an item on before its publisher goes on, such as to release it")
        void passesOnBeforeRelease() {
            MutinyPipeline<String, Boolean> pipeline = MutinyPipeline.<String>builder("release")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().<AtomicBoolean>emitter(emitter -> {
                        AtomicBoolean open = new AtomicBoolean(true);
                        emitter.complete(open);
                        open.set(false);
                    }).plug(run.step("open")).map(AtomicBoolean::get));

            subscribe(pipeline.run("21")).awaitItem().assertItem(true);
        }

        @Test
        @DisplayName("Gives a step the context the run is subscribed with")
        void passesContext() {
            Context context = Context.of("tenant", "acme");
            MutinyPipeline<String, Context> pipeline = MutinyPipeline.<String>builder("context")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().context(given -> Uni.createFrom().item(given))
                            .plug(run.step("tenant")));

            pipeline.run("21").subscribe().withSubscriber(UniAssertSubscriber.create(context))
                    .awaitItem()
                    .assertItem(context);
        }

        @Test
        @DisplayName("Records the steps of the chain the body builds")
        void recordsSteps() {
            MutinyPipeline<String, Integer> pipeline = MutinyPipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().item(() -> Integer.parseInt(input))
                            .plug(run.step("parse"))
                            .chain(value -> Uni.createFrom().item(value * 2).plug(run.step("double"))));

            subscribe(pipeline.run("21")).awaitItem().assertItem(42);
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED), tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Makes a step current while its publisher is subscribed")
        void currentWhileSubscribed() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("subscribed")
                    .options(options)
                    .body((input, run) -> Uni.createFrom().item(() -> {
                        StepContext.current().attribute("step", StepContext.current().name());
                        return input;
                    }).plug(run.step("lookup")));

            subscribe(pipeline.run("C-42")).awaitItem().assertItem("C-42");
            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("step", "lookup");
        }

        @Test
        @DisplayName("Records what a step gives its context, the key, the skipped steps and the run's values")
        void recordsDetails() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("details")
                    .options(options)
                    .body((input, run) -> {
                        assertThat(run.pipeline()).isEqualTo("details");
                        run.key(input);
                        run.attribute("source", "queue").note("received");
                        run.skip("alert");
                        return run.step("lookup", step -> Uni.createFrom().item("C-42")
                                .invoke(customer -> step.attribute("customer", customer)));
                    });

            subscribe(pipeline.run("K-1")).awaitItem().assertItem("C-42");
            RunReport report = writer.single();
            assertThat(report.key()).isEqualTo("K-1");
            assertThat(report.attributes()).containsEntry("source", "queue");
            assertThat(report.notes()).extracting(Note::message).containsExactly("received");
            assertThat(outcomes(report)).containsExactly(tuple("alert", SKIPPED), tuple("lookup", SUCCEEDED));
        }

        @Test
        @DisplayName("Rejects with a check, and goes on through the rules when the pipeline continues")
        void checksAndContinues() {
            MutinyPipeline<Integer, Integer> stopping = MutinyPipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .chain(() -> Uni.createFrom().item(input).plug(run.step("persist"))));
            MutinyPipeline<Integer, Integer> continuing = MutinyPipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .chain(() -> Uni.createFrom().<Integer>failure(new RejectedException("must be even"))
                                    .plug(run.rule("even")))
                            .chain(() -> run.rule("odd", step -> Uni.createFrom().item(input)))
                            .chain(() -> Uni.createFrom().item(input).plug(run.step("persist"))));

            subscribe(stopping.run(-1)).awaitFailure().assertFailedWith(RejectedException.class);
            subscribe(continuing.run(-1)).awaitFailure().assertFailedWith(RejectedException.class);

            assertThat(outcomes(writer.reports().get(0))).containsExactly(tuple("positive", REJECTED));
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("positive", REJECTED),
                    tuple("even", REJECTED), tuple("odd", SUCCEEDED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Emits whether a check holds, and fails with its reason when it does not")
        void emitsCheck() {
            MutinyPipeline<Integer, Boolean> continuing = MutinyPipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive"));
            AtomicReference<Throwable> seen = new AtomicReference<>();
            MutinyPipeline<Integer, Boolean> stopping = MutinyPipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .onFailure().invoke(seen::set));

            subscribe(continuing.run(1)).awaitItem().assertItem(true);
            assertThat(continuing.evaluate(-1).await().indefinitely().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(stopping.evaluate(-1).await().indefinitely().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(seen.get()).isInstanceOf(RejectedException.class).hasMessage("must be positive");
        }

        @Test
        @DisplayName("Rejects a run whose body wraps the rejection of a step, and fails one failing to handle it")
        void tellsWrappingFromFailing() {
            MutinyPipeline<Boolean, Boolean> pipeline = MutinyPipeline.<Boolean>builder("recovering")
                    .options(options)
                    .body((wrapping, run) -> {
                        Uni<Boolean> credit = run.check("credit", () -> false, "no credit");
                        return wrapping
                                ? credit.onFailure().transform(error -> new IllegalStateException("refused", error))
                                : credit.onFailure().recoverWithItem(() -> {
                                    throw new IllegalStateException("fallback down");
                                });
                    });

            subscribe(pipeline.run(true)).awaitFailure().assertFailedWith(IllegalStateException.class, "refused");
            subscribe(pipeline.run(false)).awaitFailure().assertFailedWith(CompositeException.class);

            assertThat(writer.reports()).extracting(RunReport::outcome)
                    .containsExactly(Outcome.REJECTED, Outcome.FAILED);
        }

        @Test
        @DisplayName("Rejects a run whose body collects the failures of its steps, the only one being a rejection")
        void rejectsCollected() {
            MutinyPipeline<String, List<Boolean>> pipeline = MutinyPipeline.<String>builder("collecting")
                    .options(options)
                    .body((input, run) -> Uni.join()
                            .all(run.check("credit", () -> false, "no credit"), run.check("stock", () -> true, "none"))
                            .andCollectFailures());

            subscribe(pipeline.run("value")).awaitFailure().assertFailedWith(CompositeException.class);

            assertThat(writer.single().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(writer.single().decidingPaths()).containsExactly("credit");
        }

        @Test
        @DisplayName("Refuses a check without reason when called, rather than rejecting without one")
        void refusesCheckWithoutReason() {
            MutinyPipeline<String, Boolean> pipeline = MutinyPipeline.<String>builder("unexplained")
                    .options(options)
                    .body((input, run) -> run.check("credit", () -> false, null));

            subscribe(pipeline.run("value")).awaitFailure().assertFailedWith(NullPointerException.class, "reason");
        }

        @Test
        @DisplayName("Fails a run whose body throws while building its chain")
        void failsBuilding() {
            MutinyPipeline<String, String> pipeline = MutinyPipeline.<String>builder("broken")
                    .options(options)
                    .body((input, run) -> {
                        throw new IllegalStateException("No chain");
                    });

            subscribe(pipeline.run("value")).awaitFailure().assertFailedWith(IllegalStateException.class, "No chain");
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
        }

    }

}
