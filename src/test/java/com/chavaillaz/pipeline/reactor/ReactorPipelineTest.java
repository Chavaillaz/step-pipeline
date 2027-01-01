package com.chavaillaz.pipeline.reactor;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.io.IOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import reactor.core.Disposable;
import reactor.core.Exceptions;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.util.context.Context;

import com.chavaillaz.pipeline.Endless;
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

@DisplayName("Reactor pipeline")
class ReactorPipelineTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("intake")
            .options(options)
            .map("parse", Integer::parseInt)
            .check("positive", value -> value > 0, "must be positive")
            .flatMap("double", value -> Mono.just(value * 2))
            .step("persist", value -> Mono.empty())
            .build();

    @Nested
    @DisplayName("Declared steps")
    class Declared {

        @Test
        @DisplayName("Emits the value the steps produced")
        void emitsValue() {
            StepVerifier.create(intake.run("21")).expectNext(42).verifyComplete();

            assertThat(intake.name()).isEqualTo("intake");
            assertThat(writer.single().outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", SUCCEEDED), tuple("double", SUCCEEDED), tuple("persist", SUCCEEDED));
        }

        @Test
        @DisplayName("Times each step from the start of the run, with the ticker of the options")
        void timesSteps() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("timed")
                    .options(options)
                    .flatMap("slow", value -> Mono.fromCallable(() -> {
                        ticker.advanceMillis(30);
                        return value;
                    }))
                    .flatMap("fast", value -> Mono.fromCallable(() -> {
                        ticker.advanceMillis(2);
                        return value;
                    }))
                    .build();

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

            assertThat(writer.single().steps()).extracting(StepResult::start, StepResult::duration)
                    .containsExactly(tuple(Duration.ZERO, Duration.ofMillis(30)),
                            tuple(Duration.ofMillis(30), Duration.ofMillis(2)));
        }

        @Test
        @DisplayName("Leaves the conditions and the code after the run out of the steps before them")
        void leavesStepsBehind() {
            AtomicReference<String> inCondition = new AtomicReference<>();
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("behind")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("audit", value -> Mono.empty())
                    .when(value -> {
                        inCondition.set(StepContext.current().name());
                        return true;
                    })
                    .build();

            StepVerifier.create(pipeline.run("21").map(value -> StepContext.current().name()))
                    .expectNext("")
                    .verifyComplete();
            assertThat(inCondition).hasValue("");
        }

        @Test
        @DisplayName("Runs nothing before subscription, and anew at each subscription")
        void runsAtSubscription() {
            Mono<Integer> run = intake.run("1");
            assertThat(writer.reports()).isEmpty();

            run.block();
            run.block();

            assertThat(writer.reports()).hasSize(2);
        }

        @Test
        @DisplayName("Fails with a rejection naming the step of a check that does not hold")
        void rejectsCheck() {
            StepVerifier.create(intake.run("-1"))
                    .expectErrorSatisfies(error -> assertThat(error)
                            .isInstanceOf(RejectedException.class)
                            .hasMessage("intake rejected by positive: must be positive"))
                    .verify();

            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("positive", REJECTED), tuple("double", NOT_RUN), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Emits how each run ended without failing, a stream going on after a rejection")
        void evaluatesStream() {
            List<Outcome> outcomes = Flux.just("1", "-1", "x", "2")
                    .concatMap(intake::evaluate)
                    .map(PipelineResult::outcome)
                    .collectList()
                    .block();

            assertThat(outcomes).containsExactly(Outcome.SUCCEEDED, Outcome.REJECTED, Outcome.FAILED,
                    Outcome.SUCCEEDED);
        }

        @Test
        @DisplayName("Fails a step whose publisher completes without the value the next steps need")
        void failsEmptyStep() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("lookup")
                    .options(options)
                    .flatMap("find", value -> Mono.<String>empty())
                    .build();

            StepVerifier.create(pipeline.run("id"))
                    .expectErrorSatisfies(error -> assertThat(error)
                            .isInstanceOf(NoSuchElementException.class)
                            .hasMessage("The step find completed without a value"))
                    .verify();
        }

        @Test
        @DisplayName("Fails a synchronous step producing no value")
        void failsNullStep() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("nulls")
                    .options(options)
                    .map("nothing", value -> (String) null)
                    .build();

            StepVerifier.create(pipeline.run("id"))
                    .expectErrorMessage("The step nothing produced no value")
                    .verify();
        }

        @Test
        @DisplayName("Fails a run given no input before any step, as Reactor carries no null")
        void failsNullInput() {
            String tombstone = null;

            PipelineResult<Integer> result = intake.evaluate(tombstone).block();

            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                    failed -> assertThat(failed.error()).isInstanceOf(NullPointerException.class));
            assertThat(outcomes(result.report())).containsExactly(tuple("parse", NOT_RUN),
                    tuple("positive", NOT_RUN), tuple("double", NOT_RUN), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Fails with the exception a step failed with, unchanged, even checked")
        void failsUnchanged() {
            IOException thrown = new IOException("Disk full");
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("io")
                    .options(options)
                    .flatMap("write", value -> Mono.<String>error(thrown))
                    .build();

            StepVerifier.create(pipeline.run("id")).verifyErrorMatches(error -> error == thrown);
            assertThat(outcomes(writer.single())).containsExactly(tuple("write", FAILED));
        }

        @Test
        @DisplayName("Fails with the exception of the application rejecting the input, unchanged")
        void rejectsOnApplicationException() {
            IllegalArgumentException thrown = new IllegalArgumentException("Unknown currency");
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("currency")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .rule("currency", value -> Mono.error(thrown))
                    .build();

            StepVerifier.create(pipeline.run("id")).verifyErrorMatches(error -> error == thrown);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.REJECTED);
        }

        @Test
        @DisplayName("Records a checked exception thrown through Exceptions.propagate, rather than the one wrapping it")
        void unwrapsPropagated() {
            IOException thrown = new IOException("Bad JSON");
            PipelineOptions rejecting = options.toBuilder().rejectOn(IOException.class).build();
            ReactorPipeline<String, String> step = ReactorPipeline.<String>builder("step")
                    .options(rejecting)
                    .<String>map("parse", value -> {
                        throw Exceptions.propagate(thrown);
                    })
                    .build();
            ReactorPipeline<String, String> condition = ReactorPipeline.<String>builder("condition")
                    .options(rejecting)
                    .step("parse", value -> Mono.empty())
                    .when(value -> {
                        throw Exceptions.propagate(thrown);
                    })
                    .build();
            ReactorPipeline<String, String> body = ReactorPipeline.<String>builder("body")
                    .options(rejecting)
                    .body((input, run) -> {
                        throw Exceptions.propagate(thrown);
                    });

            for (ReactorPipeline<String, String> pipeline : List.of(step, condition, body)) {
                StepVerifier.create(pipeline.run("id")).verifyErrorMatches(error -> error == thrown);
            }

            assertThat(writer.reports()).extracting(RunReport::error).containsOnly(thrown);
            assertThat(writer.reports()).extracting(RunReport::outcome).containsOnly(Outcome.REJECTED);
            assertThat(writer.reports()).extracting(RunReport::decidingPaths)
                    .containsExactly(List.of("parse"), List.of("parse"), List.of());
        }

        @Test
        @DisplayName("Awaits the publisher of a step, the value passing on unchanged")
        void awaitsStep() {
            AtomicBoolean saved = new AtomicBoolean();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("save")
                    .options(options)
                    .step("save", value -> Mono.fromRunnable(() -> saved.set(true)))
                    .build();

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();
            assertThat(saved).isTrue();
        }

        @Test
        @DisplayName("Skips a step whose condition does not hold")
        void skipsStep() {
            ReactorPipeline<Integer, Integer> pipeline = ReactorPipeline.<Integer>builder("alerts")
                    .options(options)
                    .step("alert", value -> Mono.empty()).when(value -> value > 100)
                    .build();

            StepVerifier.create(pipeline.run(5)).expectNext(5).verifyComplete();
            assertThat(outcomes(writer.single())).containsExactly(tuple("alert", SKIPPED));
        }

        @Test
        @DisplayName("Fails the step whose condition throws, and goes on past a rule whose condition rejects")
        void failsCondition() {
            ReactorPipeline<Integer, Integer> failing = ReactorPipeline.<Integer>builder("conditions")
                    .options(options)
                    .step("alert", value -> Mono.empty())
                    .when(value -> {
                        throw new IllegalStateException("No threshold");
                    })
                    .build();
            ReactorPipeline<Integer, Integer> rejecting = ReactorPipeline.<Integer>builder("rejecting")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .rule("known", value -> Mono.empty())
                    .when(value -> {
                        throw new RejectedException("unknown");
                    })
                    .check("positive", value -> value > 0, "must be positive")
                    .build();

            StepVerifier.create(failing.run(5)).verifyErrorMessage("No threshold");
            assertThat(outcomes(writer.reports().getFirst())).containsExactly(tuple("alert", FAILED));
            StepVerifier.create(rejecting.evaluate(5))
                    .assertNext(result -> assertThat(outcomes(result.report()))
                            .containsExactly(tuple("known", REJECTED), tuple("positive", SUCCEEDED)))
                    .verifyComplete();
        }

        @Test
        @DisplayName("Puts the name and key of the run in MDC for its conditions, and removes them even when one throws")
        void putsFieldsDuringConditions() {
            List<Map<String, String>> fields = new ArrayList<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("intake")
                    .options(options)
                    .key(value -> "ORD-" + value)
                    .step("lookup", value -> Mono.empty())
                    .when(value -> fields.add(MDC.getCopyOfContextMap()))
                    .step("alert", value -> Mono.empty())
                    .when(value -> {
                        fields.add(MDC.getCopyOfContextMap());
                        throw new IllegalStateException("No threshold");
                    })
                    .build();

            StepVerifier.create(pipeline.run("4")).verifyErrorMessage("No threshold");

            assertThat(fields).hasSize(2).allSatisfy(seen -> assertThat(seen)
                    .containsOnly(entry("pipeline.name", "intake"), entry("pipeline.key", "ORD-4")));
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Throws an error the JVM cannot recover from out of run and evaluate, as Reactor does, once the "
                + "summary is written")
        void throwsFatalError() {
            ReactorPipeline<String, String> function = ReactorPipeline.<String>builder("function")
                    .options(options)
                    .step("deep", value -> {
                        throw new StackOverflowError("Too deep");
                    })
                    .build();
            ReactorPipeline<String, String> subscription = ReactorPipeline.<String>builder("subscription")
                    .options(options)
                    .step("deep", value -> Mono.fromCallable(() -> {
                        throw new StackOverflowError("Too deep");
                    }))
                    .build();
            ReactorPipeline<String, String> condition = ReactorPipeline.<String>builder("condition")
                    .options(options)
                    .step("alert", value -> Mono.empty())
                    .when(value -> {
                        throw new StackOverflowError("No threshold");
                    })
                    .build();
            ReactorPipeline<String, String> body = ReactorPipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> {
                        throw new StackOverflowError("No chain");
                    });

            for (ReactorPipeline<String, String> pipeline : List.of(function, subscription, condition, body)) {
                assertThatExceptionOfType(StackOverflowError.class).isThrownBy(() -> pipeline.run("value").block());
                assertThatExceptionOfType(StackOverflowError.class)
                        .isThrownBy(() -> pipeline.evaluate("value").block());
            }

            assertThat(writer.reports()).extracting(RunReport::outcome).hasSize(8).containsOnly(Outcome.FAILED);
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("deep", FAILED));
            assertThat(outcomes(writer.reports().get(3))).containsExactly(tuple("deep", FAILED));
            assertThat(outcomes(writer.reports().get(5))).containsExactly(tuple("alert", FAILED));
        }

        @Test
        @DisplayName("Leaves the thread signalling the interruption of a step as it is")
        void leavesInterruption() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("interrupted")
                    .options(options)
                    .step("wait", value -> Mono.error(new InterruptedException("Stopped")))
                    .build();

            assertThat(pipeline.evaluate("value").block()).isInstanceOf(PipelineResult.Failed.class);
            assertThat(Thread.interrupted()).isFalse();
        }

        @Test
        @DisplayName("Writes the summary of a cancelled run, naming the step it was running")
        void summarizesCancellation() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("slow")
                    .options(options)
                    .flatMap("wait", value -> Mono.<String>never())
                    .step("send", value -> Mono.empty())
                    .build();

            Disposable subscription = pipeline.run("value").subscribe();
            subscription.dispose();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(tuple("wait", CANCELLED), tuple("send", NOT_RUN));
        }

        @Test
        @DisplayName("Writes the summary of a run that a timeout cancelled")
        void summarizesTimeout() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("timeout")
                    .options(options)
                    .flatMap("wait", value -> Mono.<String>never())
                    .build();

            StepVerifier.create(pipeline.run("value").timeout(Duration.ofMillis(50)))
                    .expectError(java.util.concurrent.TimeoutException.class)
                    .verify();

            assertThat(writer.single().outcome()).isEqualTo(Outcome.CANCELLED);
        }

        @Test
        @DisplayName("Starts no step once its run is cancelled, nor tests its condition, the step before ending late")
        void cancelsRun() {
            CompletableFuture<String> lookup = new CompletableFuture<>();
            AtomicBoolean persisted = new AtomicBoolean();
            AtomicBoolean tested = new AtomicBoolean();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("slow")
                    .options(options.toBuilder().summaryWriter(report -> {
                        writer.write(report);
                        // Ends the step as its run is cancelled, as a value on its way from another thread does
                        lookup.complete("found");
                    }).build())
                    .flatMap("lookup", value -> Mono.fromFuture(lookup))
                    .step("persist", value -> Mono.fromRunnable(() -> persisted.set(true)))
                    .when(value -> {
                        tested.set(true);
                        return true;
                    })
                    .build();

            pipeline.evaluate("value").subscribe().dispose();

            assertThat(persisted).isFalse();
            assertThat(tested).isFalse();
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(tuple("lookup", CANCELLED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Runs the rules following a rejection when the pipeline continues after one")
        void continuesRules() {
            ReactorPipeline<Integer, Integer> pipeline = ReactorPipeline.<Integer>builder("rules")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .check("positive", value -> value > 0, "must be positive")
                    .rules(List.of(2, 3), divisor -> "divisible by " + divisor, (divisor, value) ->
                            value % divisor == 0 ? Mono.empty() : Mono.error(new RejectedException("not " + divisor)))
                    .step("persist", value -> Mono.empty())
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate(-3).block();

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(outcomes(result.report())).containsExactly(tuple("positive", REJECTED),
                    tuple("divisible by 2", REJECTED), tuple("divisible by 3", SUCCEEDED),
                    tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Runs thousands of steps completing at once without running out of stack")
        void runsManySteps() {
            ReactorPipeline<Integer, Integer> pipeline = ReactorPipeline.<Integer>builder("catalog")
                    .options(options)
                    .rules(IntStream.range(0, 10_000).boxed().toList(), rule -> "rule " + rule,
                            (rule, value) -> Mono.empty())
                    .map("double", value -> value * 2)
                    .build();

            StepVerifier.create(pipeline.run(21)).expectNext(42).verifyComplete();
            assertThat(writer.single().steps()).hasSize(10_001);
        }

        @Test
        @DisplayName("Gives the discard hook of the subscriber none of the steps left after a failure")
        void discardsNoStep() {
            ReactorPipeline<Integer, Integer> pipeline = ReactorPipeline.<Integer>builder("catalog")
                    .options(options)
                    .flatMap("load", value -> Mono.<Integer>error(new IllegalStateException("Unavailable")))
                    .rules(IntStream.range(0, 40).boxed().toList(), rule -> "rule " + rule,
                            (rule, value) -> Mono.empty())
                    .build();
            AtomicInteger discarded = new AtomicInteger();

            StepVerifier.create(pipeline.run(1).doOnDiscard(Object.class, item -> discarded.incrementAndGet()))
                    .verifyError(IllegalStateException.class);
            assertThat(discarded).hasValue(0);
        }

        @Test
        @DisplayName("Records the attributes given from the callbacks of a publisher to the context its function captured")
        void recordsAttributes() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("attributes")
                    .options(options)
                    .flatMap("lookup", value -> {
                        StepContext step = StepContext.current();
                        return Mono.just(value)
                                .publishOn(Schedulers.parallel())
                                .doOnNext(found -> step.attribute("customer", found));
                    })
                    .map("upper", value -> value.toUpperCase(java.util.Locale.ROOT))
                    .build();

            StepVerifier.create(pipeline.run("c-42")).expectNext("C-42").verifyComplete();
            assertThat(writer.single().steps().getFirst().attributes()).containsEntry("customer", "c-42");
        }

        @Test
        @DisplayName("Makes the first step current for the code its publisher runs once requested")
        void keepsFirstStepWhenRequested() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("requested")
                    .options(options)
                    .flatMap("lookup", value -> Mono.fromCallable(() -> {
                        StepContext.current().attribute("customer", value);
                        return value;
                    }))
                    .map("upper", value -> value.toUpperCase(java.util.Locale.ROOT))
                    .build();

            StepVerifier.create(pipeline.run("c-42")).expectNext("C-42").verifyComplete();
            assertThat(step(writer.single(), "lookup").attributes()).containsEntry("customer", "c-42");
        }

        @Test
        @DisplayName("Leaves the key of another run out of MDC, such as of one calling it from a step")
        void leavesOtherKeyOut() {
            AtomicReference<Map<String, String>> fields = new AtomicReference<>();
            ReactorPipeline<String, String> lookup = ReactorPipeline.<String>builder("lookup")
                    .options(options)
                    .flatMap("find", value -> Mono.fromCallable(() -> {
                        fields.set(MDC.getCopyOfContextMap());
                        return value;
                    }))
                    .build();
            Pipeline<String, String> intake = Pipeline.<String>builder("order-intake")
                    .options(options)
                    .key(value -> "ORD-" + value)
                    .step("enrich", value -> lookup.run(value).block())
                    .build();

            intake.run("4");

            assertThat(fields.get()).containsOnly(entry("pipeline.name", "lookup"), entry("pipeline.step", "find"));
        }

        @Test
        @DisplayName("Refuses a condition on a step producing the value of the next ones")
        void refusesConditionOnMap() {
            ReactorPipeline.Builder<String, Integer> builder = ReactorPipeline.<String>builder("map")
                    .flatMap("parse", value -> Mono.just(Integer.parseInt(value)));

            assertThatIllegalStateException().isThrownBy(() -> builder.when(value -> true));
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Signals the end of a run on another thread, where the text of its key overflows the stack")
        void signalsWithoutEndlessKey() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("unkeyed")
                    .options(options)
                    .body((input, run) -> Mono.just(input)
                            .publishOn(Schedulers.parallel())
                            .doOnNext(value -> run.key(new Endless())));

            StepVerifier.create(pipeline.run("value"))
                    .expectNext("value")
                    .expectComplete()
                    .verify(Duration.ofSeconds(5));
            assertThat(writer.single().key()).isNull();
        }

        @Test
        @DisplayName("Leaves the code after a step out of it, even when the step emits at once")
        void leavesStepAfterSignal() {
            AtomicReference<String> inside = new AtomicReference<>();
            AtomicReference<String> after = new AtomicReference<>();
            AtomicReference<String> field = new AtomicReference<>("unset");
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("after")
                    .options(options)
                    .body((input, run) -> Mono.fromCallable(() -> {
                                inside.set(StepContext.current().name());
                                return Integer.parseInt(input);
                            })
                            .transform(run.step("parse"))
                            .map(value -> {
                                after.set(StepContext.current().name());
                                field.set(MDC.get("pipeline.step"));
                                run.attribute("parsed", value);
                                return value;
                            }));

            StepVerifier.create(pipeline.run("21")).expectNext(21).verifyComplete();
            assertThat(inside).hasValue("parse");
            assertThat(after).hasValue("");
            assertThat(field.get()).isNull();
            assertThat(writer.single().attributes()).containsEntry("parsed", 21);
        }

        @Test
        @DisplayName("Keeps the step for the code its publisher runs after emitting at once")
        void keepsStepAfterSignal() {
            AtomicReference<String> closing = new AtomicReference<>();
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("finally")
                    .options(options)
                    .body((input, run) -> Mono.fromCallable(() -> Integer.parseInt(input))
                            .doFinally(signal -> closing.set(StepContext.current().name()))
                            .transform(run.step("parse")));

            StepVerifier.create(pipeline.run("21")).expectNext(21).verifyComplete();
            assertThat(closing).hasValue("parse");
            assertThat(StepContext.current().name()).isEmpty();
        }

        @Test
        @DisplayName("Keeps the step of a synchronous pipeline emitting from it the value of a step")
        void keepsSynchronousStepAfterSignal() {
            AtomicReference<String> field = new AtomicReference<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("receiver")
                    .options(options)
                    .body((input, run) -> Mono.<String>create(sink -> Pipeline.<String>builder("reader")
                                    .options(options)
                                    .step("read", value -> {
                                        sink.success(value);
                                        StepContext.current().attribute("length", value.length());
                                        field.set(MDC.get("pipeline.step"));
                                    })
                                    .build()
                                    .run(input))
                            .transform(run.step("receive")));

            StepVerifier.create(pipeline.run("21")).expectNext("21").verifyComplete();
            assertThat(writer.reports()).extracting(RunReport::pipeline).containsExactly("receiver", "reader");
            assertThat(step(writer.reports().getLast(), "read").attributes()).containsEntry("length", 2);
            assertThat(field).hasValue("read");
        }

        @Test
        @DisplayName("Passes a value on before its publisher goes on, such as to release it")
        void passesOnBeforeRelease() {
            ReactorPipeline<String, Boolean> pipeline = ReactorPipeline.<String>builder("release")
                    .options(options)
                    .body((input, run) -> Mono
                            .using(() -> new AtomicBoolean(true), Mono::just, open -> open.set(false), false)
                            .transform(run.step("open"))
                            .map(AtomicBoolean::get));

            StepVerifier.create(pipeline.run("21")).expectNext(true).verifyComplete();
        }

        @Test
        @DisplayName("Leaves no step behind on a thread emitting while the step is subscribed")
        void leavesEmittingThreadAlone() throws Exception {
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("thread")
                        .options(options)
                        .body((input, run) -> Mono.<Integer>create(sink -> CompletableFuture
                                        .runAsync(() -> sink.success(Integer.parseInt(input)), executor)
                                        .join())
                                .transform(run.step("parse")));

                StepVerifier.create(pipeline.run("21")).expectNext(21).verifyComplete();
                assertThat(executor.submit(() -> StepContext.current().name()).get()).isEmpty();
                assertThat(executor.submit(() -> MDC.get("pipeline.step")).get()).isNull();
                assertThat(StepContext.current().name()).isEmpty();
                assertThat(writer.single().steps()).extracting(StepResult::outcome).containsExactly(SUCCEEDED);
            }
        }

        @Test
        @DisplayName("Gives a step the context the run is subscribed with")
        void passesContext() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("context")
                    .options(options)
                    .body((input, run) -> Mono.deferContextual(context -> Mono.just(context.<String>get("tenant")))
                            .transform(run.step("tenant")));

            StepVerifier.create(pipeline.run("21").contextWrite(Context.of("tenant", "acme")))
                    .expectNext("acme")
                    .verifyComplete();
        }

        @Test
        @DisplayName("Records the steps of the chain the body builds")
        void recordsSteps() {
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("body")
                    .options(options)
                    .body((input, run) -> Mono.fromCallable(() -> Integer.parseInt(input))
                            .transform(run.step("parse"))
                            .flatMap(value -> Mono.just(value * 2).transform(run.step("double"))));

            StepVerifier.create(pipeline.run("21")).expectNext(42).verifyComplete();
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED), tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Records what a step gives its context, the key, the skipped steps and the run's values")
        void recordsDetails() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("details")
                    .options(options)
                    .body((input, run) -> {
                        assertThat(run.pipeline()).isEqualTo("details");
                        run.key(input);
                        run.attribute("source", "queue").note("received");
                        run.skip("alert");
                        return run.step("lookup", step -> Mono.just("C-42")
                                .doOnNext(customer -> step.attribute("customer", customer)));
                    });

            StepVerifier.create(pipeline.run("K-1")).expectNext("C-42").verifyComplete();
            RunReport report = writer.single();
            assertThat(report.key()).isEqualTo("K-1");
            assertThat(report.attributes()).containsEntry("source", "queue");
            assertThat(report.notes()).extracting(Note::message).containsExactly("received");
            assertThat(outcomes(report)).containsExactly(tuple("alert", SKIPPED), tuple("lookup", SUCCEEDED));
            assertThat(report.steps().get(1).attributes()).containsEntry("customer", "C-42");
        }

        @Test
        @DisplayName("Succeeds without value when the body completes empty")
        void completesEmpty() {
            ReactorPipeline<String, Void> pipeline = ReactorPipeline.<String>builder("empty")
                    .options(options)
                    .body((input, run) -> Mono.<Void>empty().transform(run.step("nothing")));

            StepVerifier.create(pipeline.run("value")).verifyComplete();
            PipelineResult<Void> result = pipeline.evaluate("value").block();
            assertThat(result).isInstanceOfSatisfying(PipelineResult.Succeeded.class,
                    succeeded -> assertThat(succeeded.value()).isNull());
        }

        @Test
        @DisplayName("Rejects with a check, and goes on through the rules when the pipeline continues")
        void checksAndContinues() {
            ReactorPipeline<Integer, Integer> stopping = ReactorPipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .then(Mono.just(input).transform(run.step("persist"))));
            ReactorPipeline<Integer, Integer> continuing = ReactorPipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .then(Mono.<Integer>error(new RejectedException("must be even"))
                                    .transform(run.rule("even")))
                            .then(run.rule("odd", step -> Mono.just(input)))
                            .then(Mono.just(input).transform(run.step("persist"))));

            StepVerifier.create(stopping.run(-1)).verifyError(RejectedException.class);
            StepVerifier.create(continuing.run(-1)).verifyError(RejectedException.class);

            assertThat(outcomes(writer.reports().get(0))).containsExactly(tuple("positive", REJECTED));
            assertThat(outcomes(writer.reports().get(1))).containsExactly(tuple("positive", REJECTED),
                    tuple("even", REJECTED), tuple("odd", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(writer.reports().get(1).reason()).isEqualTo("must be positive; must be even");
        }

        @Test
        @DisplayName("Emits whether a check holds, and fails with its reason when it does not")
        void emitsCheck() {
            ReactorPipeline<Integer, Boolean> continuing = ReactorPipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive"));
            AtomicReference<Throwable> seen = new AtomicReference<>();
            ReactorPipeline<Integer, Boolean> stopping = ReactorPipeline.<Integer>builder("stopping")
                    .options(options)
                    .body((input, run) -> run.check("positive", () -> input > 0, "must be positive")
                            .doOnError(seen::set));

            StepVerifier.create(continuing.run(1)).expectNext(true).verifyComplete();
            StepVerifier.create(continuing.evaluate(-1).map(PipelineResult::outcome))
                    .expectNext(Outcome.REJECTED)
                    .verifyComplete();
            StepVerifier.create(stopping.evaluate(-1).map(PipelineResult::outcome))
                    .expectNext(Outcome.REJECTED)
                    .verifyComplete();
            assertThat(seen.get()).isInstanceOf(RejectedException.class).hasMessage("must be positive");
        }

        @Test
        @DisplayName("Emits false for a check whose condition rejects the input, when the pipeline continues")
        void emitsCheckRejectedByCondition() {
            AtomicReference<Boolean> holds = new AtomicReference<>();
            ReactorPipeline<Integer, Boolean> pipeline = ReactorPipeline.<Integer>builder("continuing")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((input, run) -> run.check("known", () -> {
                        throw new RejectedException("unknown");
                    }, "must be known").doOnNext(holds::set));

            StepVerifier.create(pipeline.evaluate(5).map(PipelineResult::outcome))
                    .expectNext(Outcome.REJECTED)
                    .verifyComplete();
            assertThat(holds).hasValue(false);
            assertThat(outcomes(writer.single())).containsExactly(tuple("known", REJECTED));
        }

        @Test
        @DisplayName("Rejects a run whose body wraps the rejection of a step, even when Reactor adds a trace to it")
        void rejectsWrapped() {
            ReactorPipeline<String, Boolean> pipeline = ReactorPipeline.<String>builder("wrapped")
                    .options(options)
                    .body((input, run) -> run.check("credit", () -> false, "no credit")
                            .onErrorMap(error -> new IllegalStateException("refused", error))
                            .checkpoint("credit"));

            StepVerifier.create(pipeline.run("value")).verifyErrorMessage("refused");

            assertThat(writer.single().outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(writer.single().decidingPaths()).containsExactly("credit");
        }

        @Test
        @DisplayName("Refuses a check without reason when called, rather than rejecting without one")
        void refusesCheckWithoutReason() {
            ReactorPipeline<String, Boolean> pipeline = ReactorPipeline.<String>builder("unexplained")
                    .options(options)
                    .body((input, run) -> run.check("credit", () -> false, null));

            StepVerifier.create(pipeline.run("value")).verifyErrorMessage("reason");
        }

        @Test
        @DisplayName("Records the steps a chain runs concurrently")
        void recordsConcurrentSteps() {
            CyclicBarrier together = new CyclicBarrier(2);
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("zip")
                    .options(options)
                    .body((input, run) -> Mono.zip(
                                    Mono.fromCallable(() -> together.await(10, TimeUnit.SECONDS))
                                            .subscribeOn(Schedulers.boundedElastic())
                                            .transform(run.step("left")),
                                    Mono.fromCallable(() -> together.await(10, TimeUnit.SECONDS))
                                            .subscribeOn(Schedulers.boundedElastic())
                                            .transform(run.step("right")))
                            .map(arrivals -> arrivals.getT1() + arrivals.getT2()));

            StepVerifier.create(pipeline.run("value")).expectNext(1).verifyComplete();
            assertThat(outcomes(writer.single()))
                    .containsExactlyInAnyOrder(tuple("left", SUCCEEDED), tuple("right", SUCCEEDED));
        }

        @Test
        @DisplayName("Ends a step when its subscription is cancelled, the run going on")
        void endsCancelledStep() {
            ReactorPipeline<String, Integer> pipeline = ReactorPipeline.<String>builder("race")
                    .options(options)
                    .body((input, run) -> Mono.firstWithValue(
                                    Mono.<Integer>never().transform(run.step("slow")),
                                    Mono.just(1).transform(run.step("fast")))
                            .doOnNext(value -> ticker.advanceMillis(5)));

            StepVerifier.create(pipeline.run("value")).expectNext(1).verifyComplete();
            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.SUCCEEDED);
            assertThat(outcomes(report)).containsExactly(tuple("slow", CANCELLED), tuple("fast", SUCCEEDED));
            assertThat(step(report, "slow").duration()).isZero();
        }

        @Test
        @DisplayName("Runs a compensation subscribed once its run is cancelled, missing from the summary")
        void runsCompensation() {
            AtomicBoolean released = new AtomicBoolean();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reservation")
                    .options(options)
                    .body((input, run) -> Mono.<String>never().transform(run.step("reserve"))
                            .doOnCancel(() -> Mono.fromRunnable(() -> released.set(true))
                                    .transform(run.step("release"))
                                    .subscribe()));

            pipeline.run("value").subscribe().dispose();

            assertThat(released).isTrue();
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", CANCELLED));
        }

        @Test
        @DisplayName("Records a step anew at each subscription, such as a retry")
        void recordsRetries() {
            AtomicInteger attempts = new AtomicInteger();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("retry")
                    .options(options)
                    .body((input, run) -> Mono.fromCallable(() -> {
                                if (attempts.incrementAndGet() < 2) {
                                    throw new IllegalStateException("Busy");
                                }
                                return input;
                            })
                            .transform(run.step("call"))
                            .retry(1));

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();
            assertThat(writer.single().steps()).extracting(StepResult::outcome).containsExactly(FAILED, SUCCEEDED);
        }

        @Test
        @DisplayName("Fails a run whose body throws while building its chain")
        void failsBuilding() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("broken")
                    .options(options)
                    .body((input, run) -> {
                        throw new IllegalStateException("No chain");
                    });

            StepVerifier.create(pipeline.run("value")).verifyErrorMessage("No chain");
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
        }

    }

}
