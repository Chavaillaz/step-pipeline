package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;
import static org.assertj.core.api.Assertions.tuple;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;
import java.util.function.Consumer;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Pipeline with parallel steps")
class PipelineParallelTest {

    static final int TIMEOUT = 5;

    /**
     * The deadline of a group whose steps must start before it: a busy machine can take tens of milliseconds to give
     * them a thread.
     */
    static final Duration DEADLINE = Duration.ofMillis(250);

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);
    final ExecutorService executor = Executors.newFixedThreadPool(4, Thread.ofPlatform().name("worker-", 1).factory());

    static void await(CountDownLatch latch) throws TimeoutException, InterruptedException {
        if (!latch.await(TIMEOUT, SECONDS)) {
            throw new TimeoutException("Not released in time");
        }
    }

    /**
     * Observes the steps of the runs, giving each to the action once ended, its duration taken.
     */
    static PipelineObserver onStepEnd(Consumer<StepResult> action) {
        return run -> new RunObservation() {

            @Override
            public StepObservation startStep(StepStart step) {
                return new StepObservation() {

                    @Override
                    public ObservationScope makeCurrent() {
                        return ObservationScope.noop();
                    }

                    @Override
                    public void end(StepResult result) {
                        action.accept(result);
                    }

                };
            }

            @Override
            public ObservationScope makeCurrent() {
                return ObservationScope.noop();
            }

            @Override
            public void end(RunReport report) {
                // Only the ends of the steps matter
            }

        };
    }

    @AfterEach
    void shutDown() {
        executor.shutdownNow();
    }

    @Nested
    @DisplayName("Running")
    class Running {

        @Test
        @DisplayName("Runs the steps of a group at once, then gives the next step the value unchanged")
        void runsAtOnce() {
            CyclicBarrier together = new CyclicBarrier(3);
            Set<String> threads = ConcurrentHashMap.newKeySet();
            StepConsumer<Integer> meet = value -> {
                threads.add(Thread.currentThread().getName());
                together.await(TIMEOUT, SECONDS);
            };
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .parallel(executor, group -> group
                            .step("reserve", meet)
                            .rule("fraud", meet)
                            .step("notify", meet))
                    .map("double", value -> value * 2)
                    .build();

            assertThat(pipeline.run("21")).isEqualTo(42);
            assertThat(threads).hasSize(3).doesNotContain(Thread.currentThread().getName());
            assertThat(outcomes(writer.single())).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("reserve", SUCCEEDED), tuple("fraud", SUCCEEDED),
                    tuple("notify", SUCCEEDED), tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Lists the steps in the order declared, each timed from the start of the group")
        void listsInOrder() {
            CountDownLatch quickEnded = new CountDownLatch(1);
            // Released once quick took its end: released by its function, slow could move the time on before
            PipelineObserver endings = onStepEnd(result -> {
                if (result.name().equals("quick")) {
                    quickEnded.countDown();
                }
            });
            Pipeline<String, String> pipeline = Pipeline.<String>builder("order")
                    .options(options.toBuilder().observer(endings).build())
                    .parallel(executor, group -> group
                            .step("slow", value -> {
                                await(quickEnded);
                                ticker.advanceMillis(10);
                            })
                            .step("quick", value -> ticker.advanceMillis(5)))
                    .build();

            pipeline.run("value");

            assertThat(writer.single().steps())
                    .extracting(StepResult::name, StepResult::duration)
                    .containsExactly(tuple("slow", Duration.ofMillis(15)), tuple("quick", Duration.ofMillis(5)));
        }

        @Test
        @DisplayName("Starts each step of a group at the start of the group, and the next step once all ended")
        void startsTogether() {
            // Only the last step of the group moves the time, after the start of each of them
            Pipeline<String, String> pipeline = Pipeline.<String>builder("starts")
                    .options(options)
                    .step("parse", value -> ticker.advanceMillis(2))
                    .parallel(executor, group -> group
                            .step("stock", value -> {
                            })
                            .step("fraud", value -> ticker.advanceMillis(3)))
                    .step("persist", value -> ticker.advanceMillis(1))
                    .build();

            pipeline.run("value");

            assertThat(writer.single().steps())
                    .extracting(StepResult::name, StepResult::start)
                    .containsExactly(tuple("parse", Duration.ZERO), tuple("stock", Duration.ofMillis(2)),
                            tuple("fraud", Duration.ofMillis(2)), tuple("persist", Duration.ofMillis(5)));
        }

        @Test
        @DisplayName("Runs groups declared one after the other in turn, the second one seeing what the first gave")
        void runsGroupsInTurn() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("groups")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .parallel(executor, group -> group
                            .check("even", value -> value % 2 == 0, "must be even"))
                    .parallel(executor, group -> group
                            .step("reserve", value -> {
                            }))
                    .build();

            pipeline.evaluate(3);

            assertThat(outcomes(writer.single())).containsExactly(tuple("even", REJECTED), tuple("reserve", NOT_RUN));
        }

        @Test
        @DisplayName("Passes the value on through a group without steps")
        void passesEmptyGroup() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("empty")
                    .options(options)
                    .parallel(executor, group -> group)
                    .when(value -> false)
                    .map("double", value -> value * 2)
                    .build();

            assertThat(pipeline.run(21)).isEqualTo(42);
            assertThat(outcomes(writer.single())).containsExactly(tuple("double", SUCCEEDED));
        }

        @Test
        @DisplayName("Reports the steps of a group the run did not reach as not run")
        void reportsUnreached() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("unreached")
                    .options(options)
                    .check("positive", value -> value > 0, "must be positive")
                    .parallel(executor, group -> group
                            .step("reserve", value -> {
                            })
                            .step("notify", value -> {
                            }))
                    .build();

            pipeline.evaluate(-1);

            assertThat(outcomes(writer.single())).containsExactly(
                    tuple("positive", REJECTED), tuple("reserve", NOT_RUN), tuple("notify", NOT_RUN));
        }

    }

    @Nested
    @DisplayName("Context")
    class Context {

        @Test
        @DisplayName("Gives each step on its thread its context, its field and the MDC of the thread of the run")
        void handsContextOver() {
            Map<String, Map<String, String>> fields = new ConcurrentHashMap<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("context")
                    .options(options)
                    .key(value -> "K-" + value)
                    .parallel(executor, group -> group
                            .step("lookup", value -> {
                                fields.put("lookup", MDC.getCopyOfContextMap());
                                StepContext.current().attribute("name", StepContext.current().name());
                            })
                            .step("quote", value -> {
                                fields.put("quote", MDC.getCopyOfContextMap());
                                StepContext.current().note("quoted {}", value);
                            }))
                    .build();

            MDC.put("request", "R-1");
            try {
                pipeline.run("1");
            } finally {
                MDC.remove("request");
            }

            assertThat(fields.get("lookup")).containsOnly(entry("request", "R-1"),
                    entry("pipeline.name", "context"), entry("pipeline.key", "K-1"), entry("pipeline.step", "lookup"));
            assertThat(fields.get("quote")).containsEntry("pipeline.step", "quote");
            List<StepResult> steps = writer.single().steps();
            assertThat(steps.get(0).attributes()).containsEntry("name", "lookup");
            assertThat(steps.get(1).notes()).extracting(Note::message).containsExactly("quoted 1");
        }

        @Test
        @DisplayName("Gives the threads of the executor back their own MDC, without step")
        void restoresThreads() throws Exception {
            AtomicReference<String> seen = new AtomicReference<>("unset");
            try (ExecutorService single = Executors.newSingleThreadExecutor()) {
                single.submit(() -> MDC.put("worker", "W-1")).get();
                Pipeline<String, String> pipeline = Pipeline.<String>builder("restore")
                        .options(options)
                        .parallel(single, group -> group
                                .step("work", value -> seen.set(MDC.get("worker"))))
                        .build();

                pipeline.run("value");

                assertThat(seen.get()).isNull();
                assertThat(single.submit(MDC::getCopyOfContextMap).get()).containsOnly(entry("worker", "W-1"));
                assertThat(single.submit(() -> StepContext.current().name()).get()).isEmpty();
            }
        }

    }

    @Nested
    @DisplayName("Failures and rejections")
    class Endings {

        @Test
        @DisplayName("Lets every step end, then fails with the first failure in their order rather than in time")
        void failsWithFirst() {
            CountDownLatch secondFailing = new CountDownLatch(1);
            IllegalStateException first = new IllegalStateException("Stock down");
            IllegalArgumentException second = new IllegalArgumentException("Fraud down");
            List<String> persisted = new CopyOnWriteArrayList<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("failing")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("reserve", value -> {
                                await(secondFailing);
                                throw first;
                            })
                            .step("fraud", value -> {
                                secondFailing.countDown();
                                throw second;
                            })
                            .step("notify", value -> {
                            }))
                    .step("persist", persisted::add)
                    .build();

            assertThatThrownBy(() -> pipeline.run("value")).isSameAs(first);
            RunReport report = writer.single();
            assertThat(report.error()).isSameAs(first);
            assertThat(outcomes(report)).containsExactly(tuple("reserve", FAILED), tuple("fraud", FAILED),
                    tuple("notify", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(persisted).isEmpty();
        }

        @Test
        @DisplayName("Fails rather than rejects when a step fails after one rejecting the value")
        void failsBeforeRejecting() {
            IllegalStateException down = new IllegalStateException("Service down");
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("mixed")
                    .options(options)
                    .parallel(executor, group -> group
                            .check("positive", value -> value > 0, "must be positive")
                            .step("lookup", value -> {
                                throw down;
                            }))
                    .build();

            assertThatThrownBy(() -> pipeline.run(-1)).isSameAs(down);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
            assertThat(outcomes(writer.single())).containsExactly(tuple("positive", REJECTED), tuple("lookup", FAILED));
        }

        @Test
        @DisplayName("Lets every step end, then stops with every rejection of the group, the next steps not run")
        void stopsOnRejections() {
            List<String> acted = new CopyOnWriteArrayList<>();
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("validation")
                    .options(options)
                    .parallel(executor, group -> group
                            .check("positive", value -> value > 0, "must be positive")
                            .check("even", value -> value % 2 == 0, "must be even")
                            .step("reserve", value -> acted.add("reserve")))
                    .step("persist", value -> acted.add("persist"))
                    .build();

            assertThatThrownBy(() -> pipeline.run(-3))
                    .isInstanceOf(RejectedException.class)
                    .hasMessage("validation rejected by positive, even: must be positive; must be even");
            assertThat(outcomes(writer.single())).containsExactly(tuple("positive", REJECTED), tuple("even", REJECTED),
                    tuple("reserve", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(acted).containsExactly("reserve");
        }

        @Test
        @DisplayName("Runs the rules of a group at once and reports every rejection when the pipeline continues")
        void continuesRules() {
            CyclicBarrier together = new CyclicBarrier(3);
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("divisors")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .parallel(executor, group -> group
                            .rules(List.of(2, 3, 5), divisor -> "divisible by " + divisor, (divisor, value) -> {
                                together.await(TIMEOUT, SECONDS);
                                if (value % divisor != 0) {
                                    throw new RejectedException("not divisible by " + divisor);
                                }
                            }))
                    .check("small", value -> value < 100, "must be small")
                    .step("persist", value -> {
                    })
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate(9);

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(result.report().reason()).isEqualTo("not divisible by 2; not divisible by 5");
            assertThat(outcomes(result.report())).containsExactly(tuple("divisible by 2", REJECTED),
                    tuple("divisible by 3", SUCCEEDED), tuple("divisible by 5", REJECTED), tuple("small", SUCCEEDED),
                    tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Runs only the rules of a group after an earlier rejection when continuing, then stops")
        void runsRulesAfterRejection() {
            List<Integer> reserved = new CopyOnWriteArrayList<>();
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("late")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .check("positive", value -> value > 0, "must be positive")
                    .parallel(executor, group -> group
                            .check("even", value -> value % 2 == 0, "must be even")
                            .step("reserve", reserved::add)
                            .check("small", value -> value < 100, "must be small"))
                    .rule("final", value -> {
                    })
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate(-3);

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(result.report().reason()).isEqualTo("must be positive; must be even");
            assertThat(outcomes(result.report())).containsExactly(tuple("positive", REJECTED),
                    tuple("even", REJECTED), tuple("reserve", NOT_RUN), tuple("small", SUCCEEDED),
                    tuple("final", NOT_RUN));
            assertThat(reserved).isEmpty();
        }

        @Test
        @DisplayName("Runs every step of a group whatever the others give, even on an executor running them in turn")
        void runsWhateverOthersGive() {
            List<Integer> reserved = new CopyOnWriteArrayList<>();
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("in-turn")
                    .options(options)
                    .onRejection(RejectionPolicy.CONTINUE)
                    .parallel(Runnable::run, group -> group
                            .check("even", value -> value % 2 == 0, "must be even")
                            .step("reserve", reserved::add))
                    .step("persist", value -> {
                    })
                    .build();

            pipeline.evaluate(3);

            assertThat(outcomes(writer.single())).containsExactly(tuple("even", REJECTED),
                    tuple("reserve", SUCCEEDED), tuple("persist", NOT_RUN));
            assertThat(reserved).containsExactly(3);
        }

        @Test
        @DisplayName("Skips a step of a group whose condition does not hold, and a whole group under a condition")
        void skipsSteps() {
            Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("conditions")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("audit", value -> {
                            })
                            .when(value -> value > 10)
                            .step("count", value -> {
                            }))
                    .parallel(executor, group -> group
                            .step("notify", value -> {
                            })
                            .step("archive", value -> {
                            }))
                    .when(value -> value % 2 == 0)
                    .build();

            pipeline.run(5);

            assertThat(outcomes(writer.single())).containsExactly(tuple("audit", SKIPPED), tuple("count", SUCCEEDED),
                    tuple("notify", SKIPPED), tuple("archive", SKIPPED));
        }

        @Test
        @DisplayName("Tests the conditions of a group before any of its steps starts, none seeing what a step did")
        void testsConditionsFirst() {
            AtomicBoolean open = new AtomicBoolean(true);
            // An executor running the steps in turn, so that the first one ends before the next one starts
            Pipeline<String, String> pipeline = Pipeline.<String>builder("order")
                    .options(options)
                    .parallel(Runnable::run, group -> group
                            .step("reserve", value -> open.set(false))
                            .step("charge", value -> {
                            }))
                    .when(value -> open.get())
                    .build();

            pipeline.run("value");

            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", SUCCEEDED),
                    tuple("charge", SUCCEEDED));
        }

        @Test
        @DisplayName("Fails the step whose condition fails, the other steps of its group running still")
        void failsCondition() {
            IllegalStateException broken = new IllegalStateException("Broken condition");
            List<String> ran = new CopyOnWriteArrayList<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("condition")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("audit", ran::add)
                            .when(value -> {
                                throw broken;
                            })
                            .step("count", ran::add))
                    .build();

            assertThatThrownBy(() -> pipeline.run("value")).isSameAs(broken);
            assertThat(outcomes(writer.single())).containsExactly(tuple("audit", FAILED), tuple("count", SUCCEEDED));
            assertThat(ran).containsExactly("value");
        }

        @Test
        @DisplayName("Fails the step its executor refuses, the other steps of its group running still")
        void failsRefusedStep() {
            RejectedExecutionException full = new RejectedExecutionException("Queue full");
            AtomicInteger submitted = new AtomicInteger();
            Executor refusingSecond = task -> {
                if (submitted.incrementAndGet() == 2) {
                    throw full;
                }
                task.run();
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("refused")
                    .options(options)
                    .parallel(refusingSecond, group -> group
                            .step("reserve", value -> {
                            })
                            .step("fraud", value -> {
                            })
                            .step("notify", value -> {
                            }))
                    .build();

            assertThatThrownBy(() -> pipeline.run("value")).isSameAs(full);
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", SUCCEEDED), tuple("fraud", FAILED),
                    tuple("notify", SUCCEEDED));
        }

        @Test
        @DisplayName("Fails the step its executor cancels, such as one cancelling the tasks it holds when shut down")
        void failsCancelledStep() {
            Executor cancelling = task -> ((Future<?>) task).cancel(false);
            Pipeline<String, String> pipeline = Pipeline.<String>builder("cancelled")
                    .options(options)
                    .parallel(cancelling, group -> group
                            .step("reserve", value -> {
                            }))
                    .build();

            assertThatThrownBy(() -> pipeline.run("value")).isInstanceOf(CancellationException.class);
            assertThat(writer.single().outcome()).isEqualTo(Outcome.FAILED);
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", CANCELLED));
        }

        @Test
        @DisplayName("Rethrows an error the JVM cannot recover from thrown while a step is recorded, ending it with it")
        void rethrowsRecordingError() {
            // The guard of the condition rethrows an error the JVM cannot recover from, out of the task of the step
            PipelineOptions fatal = options.toBuilder().rejectOn(error -> {
                if (error instanceof IllegalStateException) {
                    throw new StackOverflowError("Too deep");
                }
                return false;
            }).build();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("recording")
                    .options(fatal)
                    .parallel(executor, group -> group
                            .step("lookup", value -> {
                                throw new IllegalStateException("Service down");
                            }))
                    .build();

            assertThatThrownBy(() -> pipeline.evaluate("value")).isInstanceOf(StackOverflowError.class);
            assertThat(writer.single().steps()).singleElement().satisfies(step -> {
                assertThat(step.outcome()).isEqualTo(FAILED);
                assertThat(step.error()).isInstanceOf(StackOverflowError.class);
            });
        }

        @Test
        @DisplayName("Rethrows an error the JVM cannot recover from once every step ended, over an earlier failure")
        void rethrowsFatal() {
            OutOfMemoryError fatal = new OutOfMemoryError("Simulated");
            Pipeline<String, String> pipeline = Pipeline.<String>builder("fatal")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("lookup", value -> {
                                throw new IllegalStateException("Service down");
                            })
                            .step("allocate", value -> {
                                throw fatal;
                            }))
                    .build();

            assertThatThrownBy(() -> pipeline.evaluate("value")).isSameAs(fatal);
            assertThat(writer.single().error()).isSameAs(fatal);
            assertThat(outcomes(writer.single())).containsExactly(tuple("lookup", FAILED), tuple("allocate", FAILED));
        }

    }

    @Nested
    @DisplayName("Interruptions")
    class Interruptions {

        @Test
        @DisplayName("Cancels the steps running when the thread of the run is interrupted, keeping its interruption")
        void cancelsSteps() throws Exception {
            CountDownLatch blocked = new CountDownLatch(2);
            CountDownLatch interrupted = new CountDownLatch(2);
            StepConsumer<String> block = value -> {
                blocked.countDown();
                try {
                    new CountDownLatch(1).await();
                } catch (InterruptedException interruption) {
                    interrupted.countDown();
                    throw interruption;
                }
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("interrupted")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("reserve", block)
                            .step("fraud", block))
                    .step("persist", value -> {
                    })
                    .build();
            AtomicReference<PipelineResult<String>> result = new AtomicReference<>();
            AtomicBoolean keptInterruption = new AtomicBoolean();
            Thread runner = Thread.ofPlatform().start(() -> {
                result.set(pipeline.evaluate("value"));
                keptInterruption.set(Thread.currentThread().isInterrupted());
            });

            await(blocked);
            runner.interrupt();
            assertThat(runner.join(Duration.ofSeconds(TIMEOUT))).isTrue();

            assertThat(result.get()).isInstanceOfSatisfying(PipelineResult.Failed.class,
                    failed -> assertThat(failed.error()).isInstanceOf(InterruptedException.class));
            assertThat(keptInterruption).isTrue();
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", CANCELLED),
                    tuple("fraud", CANCELLED), tuple("persist", NOT_RUN));
            await(interrupted);
        }

        @Test
        @DisplayName("Cancels a step that its interruption stops at once, rather than failing it")
        void cancelsBeforeInterrupting() throws Exception {
            CountDownLatch blocked = new CountDownLatch(1);
            CountDownLatch ended = new CountDownLatch(1);
            PipelineObserver endings = onStepEnd(result -> ended.countDown());
            // Slow to come back from interrupting its thread: the step the interruption stops ends meanwhile
            Executor slowToInterrupt = task -> new Thread(task) {

                @Override
                public void interrupt() {
                    super.interrupt();
                    if (Thread.currentThread() != this) {
                        try {
                            ended.await(TIMEOUT, SECONDS);
                        } catch (InterruptedException ignored) {
                            // Interrupted in turn, the thread interrupting it stops waiting
                        }
                    }
                }

            }.start();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("interrupted")
                    .options(options.toBuilder().observer(endings).build())
                    .parallel(slowToInterrupt, group -> group
                            .step("fraud", value -> {
                                blocked.countDown();
                                new CountDownLatch(1).await();
                            }))
                    .build();
            Thread runner = Thread.ofPlatform().start(() -> pipeline.evaluate("value"));

            await(blocked);
            runner.interrupt();
            assertThat(runner.join(Duration.ofSeconds(TIMEOUT))).isTrue();

            assertThat(outcomes(writer.single())).containsExactly(tuple("fraud", CANCELLED));
        }

        @Test
        @DisplayName("Starts no step still waiting for a thread once interrupted, even on the thread a step frees")
        void startsNoWaitingStep() throws Exception {
            CountDownLatch blocked = new CountDownLatch(2);
            CountDownLatch taken = new CountDownLatch(1);
            AtomicReference<Thread> slow = new AtomicReference<>();
            AtomicReference<Executor> pool = new AtomicReference<>();
            AtomicBoolean ran = new AtomicBoolean();
            // Slow to come back from interrupting the thread of lookup: the thread fraud freed takes the next task
            // meanwhile, stock, then the one queued after it
            ExecutorService executor = Executors.newFixedThreadPool(2, task -> new Thread(task) {

                @Override
                public void interrupt() {
                    super.interrupt();
                    if (this == slow.get() && Thread.currentThread() != this && taken.getCount() > 0) {
                        pool.get().execute(taken::countDown);
                        try {
                            taken.await(TIMEOUT, SECONDS);
                        } catch (InterruptedException ignored) {
                            // Interrupted in turn, the thread interrupting it stops waiting
                        }
                    }
                }

            });
            pool.set(executor);
            try {
                StepConsumer<String> blocking = value -> {
                    blocked.countDown();
                    new CountDownLatch(1).await();
                };
                Pipeline<String, String> pipeline = Pipeline.<String>builder("interrupted")
                        .options(options)
                        .parallel(executor, group -> group
                                .step("fraud", blocking)
                                .step("lookup", value -> {
                                    slow.set(Thread.currentThread());
                                    blocking.accept(value);
                                })
                                .step("stock", value -> ran.set(true)))
                        .build();
                Thread runner = Thread.ofPlatform().start(() -> pipeline.evaluate("value"));

                await(blocked);
                runner.interrupt();
                assertThat(runner.join(Duration.ofSeconds(TIMEOUT))).isTrue();
                await(taken);

                assertThat(ran).isFalse();
                assertThat(outcomes(writer.single())).containsExactly(tuple("fraud", CANCELLED),
                        tuple("lookup", CANCELLED), tuple("stock", CANCELLED));
            } finally {
                executor.shutdownNow();
            }
        }

        @Test
        @DisplayName("Starts no step of a group once a condition is interrupted, the run keeping its interruption")
        void stopsAtInterruptedCondition() {
            IllegalStateException broken = new IllegalStateException("Broken condition");
            List<String> ran = new CopyOnWriteArrayList<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, group -> group
                            .step("reserve", ran::add)
                            .step("audit", ran::add)
                            .when(String::isEmpty)
                            .step("score", ran::add)
                            .when(value -> {
                                throw broken;
                            })
                            .step("fraud", ran::add)
                            .when(value -> {
                                // As a lookup waiting on its thread does once the thread is interrupted
                                throw new InterruptedException("Lookup interrupted");
                            })
                            .step("notify", ran::add))
                    .build();

            PipelineResult<String> result = pipeline.evaluate("value");

            assertThat(Thread.interrupted()).isTrue();
            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class, failed -> assertThat(failed.error())
                    .isInstanceOf(InterruptedException.class)
                    .hasMessage("Lookup interrupted"));
            assertThat(outcomes(writer.single())).containsExactly(tuple("reserve", NOT_RUN), tuple("audit", SKIPPED),
                    tuple("score", FAILED), tuple("fraud", FAILED), tuple("notify", NOT_RUN));
            assertThat(ran).isEmpty();
        }

        @Test
        @DisplayName("Fails with the interruption of the thread of a step, kept there rather than given to the run")
        void leavesRunUninterrupted() throws Exception {
            AtomicBoolean keptByStep = new AtomicBoolean();
            CountDownLatch ended = new CountDownLatch(1);
            Executor threadPerTask = task -> Thread.ofPlatform().start(() -> {
                task.run();
                keptByStep.set(Thread.currentThread().isInterrupted());
                ended.countDown();
            });
            Pipeline<String, String> pipeline = Pipeline.<String>builder("step-interrupted")
                    .options(options)
                    .parallel(threadPerTask, group -> group
                            .step("wait", value -> {
                                throw new InterruptedException("Stopped");
                            }))
                    .build();

            PipelineResult<String> result = pipeline.evaluate("value");

            assertThat(Thread.currentThread().isInterrupted()).isFalse();
            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                    failed -> assertThat(failed.error()).isInstanceOf(InterruptedException.class));
            assertThat(outcomes(writer.single())).containsExactly(tuple("wait", FAILED));
            await(ended);
            assertThat(keptByStep).isTrue();
        }

    }

    @Nested
    @DisplayName("Deadline")
    class Deadline {

        @Test
        @DisplayName("Fails the steps still running at the deadline with a timeout, interrupting them")
        void failsLateSteps() throws Exception {
            CountDownLatch interrupted = new CountDownLatch(1);
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .parallel(executor, DEADLINE, group -> group
                            .step("stock", value -> {
                            })
                            .step("fraud", value -> {
                                try {
                                    new CountDownLatch(1).await();
                                } catch (InterruptedException interruption) {
                                    interrupted.countDown();
                                    throw interruption;
                                }
                            }))
                    .step("persist", value -> {
                    })
                    .build();

            PipelineResult<Integer> result = pipeline.evaluate("4");

            assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class, failed -> assertThat(failed.error())
                    .isInstanceOf(TimeoutException.class)
                    .hasMessage("The step fraud did not end within 250 ms"));
            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED),
                    tuple("stock", SUCCEEDED), tuple("fraud", FAILED), tuple("persist", NOT_RUN));
            await(interrupted);
        }

        @Test
        @DisplayName("Waits for the steps ending before the deadline, each keeping its own outcome")
        void waitsForStepsInTime() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, Duration.ofSeconds(TIMEOUT), group -> group
                            .step("stock", value -> Thread.sleep(50))
                            .step("fraud", value -> {
                                Thread.sleep(50);
                                throw new IllegalStateException("Card refused");
                            }))
                    .build();

            assertThatIllegalStateException().isThrownBy(() -> pipeline.run("4")).withMessage("Card refused");
            assertThat(outcomes(writer.single())).containsExactly(tuple("stock", SUCCEEDED), tuple("fraud", FAILED));
        }

        @Test
        @DisplayName("Counts the deadline from the start of the steps, once their conditions are tested")
        void leavesConditionsOut() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("stock", value -> {
                            })
                            .step("fraud", value -> {
                            })
                            .when(value -> {
                                Thread.sleep(DEADLINE);
                                return true;
                            }))
                    .build();

            pipeline.evaluate("value");

            assertThat(outcomes(writer.single())).containsExactly(tuple("stock", SUCCEEDED), tuple("fraud", SUCCEEDED));
        }

        @Test
        @DisplayName("Ends the run at the deadline without waiting for a step ignoring its interruption")
        void leavesStepsBehind() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            CountDownLatch ended = new CountDownLatch(1);
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("stubborn", value -> {
                                try {
                                    release.await(TIMEOUT, SECONDS);
                                } catch (InterruptedException ignored) {
                                    // Goes on waiting, as some blocking calls do
                                    release.await(TIMEOUT, SECONDS);
                                }
                                ended.countDown();
                            }))
                    .build();

            PipelineResult<String> result = pipeline.evaluate("value");

            assertThat(result).isInstanceOf(PipelineResult.Failed.class);
            assertThat(ended.getCount()).isOne();
            release.countDown();
            await(ended);
            assertThat(outcomes(writer.single())).containsExactly(tuple("stubborn", FAILED));
        }

        @Test
        @DisplayName("Fails a step still waiting for a thread at the deadline, which then never runs")
        void failsWaitingSteps() throws Exception {
            ExecutorService single = Executors.newSingleThreadExecutor();
            try {
                AtomicBoolean ran = new AtomicBoolean();
                // Slow to tell whether the timeout of stock rejects the value: once fraud is interrupted, its thread
                // has the time to take the task of stock, which still does not start
                PipelineOptions slow = options.toBuilder().rejectOn(error -> {
                    if ("The step stock did not end within 100 ms".equals(error.getMessage())) {
                        LockSupport.parkNanos(MILLISECONDS.toNanos(200));
                    }
                    return false;
                }).build();
                Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                        .options(slow)
                        .parallel(single, Duration.ofMillis(100), group -> group
                                .step("fraud", value -> new CountDownLatch(1).await())
                                .step("stock", value -> ran.set(true)))
                        .build();

                pipeline.evaluate("value");

                RunReport report = writer.single();
                assertThat(outcomes(report)).containsExactly(tuple("fraud", FAILED), tuple("stock", FAILED));
                assertThat(step(report, "stock").reason())
                        .isEqualTo("TimeoutException: The step stock did not end within 100 ms");
                // The thread is free once the interruption stopped fraud: stock, failed already, does not start
                single.submit(() -> {
                }).get(TIMEOUT, SECONDS);
                assertThat(ran).isFalse();
            } finally {
                single.shutdownNow();
            }
        }

        @Test
        @DisplayName("Cancels the run nested in a step the deadline ends, reporting it whole")
        void cancelsNestedRun() {
            Pipeline<String, String> screening = Pipeline.<String>builder("screening")
                    .options(options)
                    .step("lookup", value -> {
                    })
                    .step("score", value -> new CountDownLatch(1).await())
                    .build();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("screen", screening))
                    .build();

            pipeline.evaluate("value");

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("screen", FAILED));
            assertThat(outcomes(step(report, "screen").nested())).containsExactly(tuple("lookup", SUCCEEDED),
                    tuple("score", CANCELLED));
        }

        @Test
        @DisplayName("Starts no other step of the run nested in a step the deadline ends")
        void stopsNestedRun() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean flagged = new AtomicBoolean();
            Pipeline<String, String> screening = Pipeline.<String>builder("screening")
                    .options(options)
                    .step("score", value -> stubborn(release))
                    .step("flag", value -> flagged.set(true))
                    .build();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("screen", screening))
                    .build();

            pipeline.evaluate("value");
            release.countDown();
            executor.shutdown();

            assertThat(executor.awaitTermination(TIMEOUT, SECONDS)).isTrue();
            assertThat(flagged).isFalse();
            assertThat(outcomes(step(writer.single(), "screen").nested())).containsExactly(
                    tuple("score", CANCELLED), tuple("flag", NOT_RUN));
        }

        @Test
        @DisplayName("Starts no other step of the body nested in a step the deadline ends")
        void stopsNestedBody() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean flagged = new AtomicBoolean();
            Pipeline<String, String> screening = Pipeline.<String>builder("screening")
                    .options(options)
                    .body((value, run) -> {
                        run.step("score", () -> stubborn(release));
                        run.step("flag", () -> flagged.set(true));
                        return value;
                    });
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("screen", screening))
                    .build();

            pipeline.evaluate("value");
            release.countDown();
            executor.shutdown();

            assertThat(executor.awaitTermination(TIMEOUT, SECONDS)).isTrue();
            assertThat(flagged).isFalse();
            assertThat(outcomes(step(writer.single(), "screen").nested())).containsExactly(
                    tuple("score", CANCELLED));
        }

        @Test
        @DisplayName("Starts no step of the run nested in a step the deadline ends while its condition runs")
        void stopsNestedRunAtCondition() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            AtomicBoolean flagged = new AtomicBoolean();
            Pipeline<String, String> screening = Pipeline.<String>builder("screening")
                    .options(options)
                    .step("flag", value -> flagged.set(true))
                    .when(value -> stubbornly(release))
                    .build();

            evaluateLate(screening, release);

            assertThat(flagged).isFalse();
            assertThat(outcomes(step(writer.single(), "screen").nested())).containsExactly(
                    tuple("flag", NOT_RUN));
        }

        @Test
        @DisplayName("Starts no step of the group nested in a step the deadline ends while a condition runs")
        void stopsNestedGroupAtCondition() throws Exception {
            CountDownLatch release = new CountDownLatch(1);
            List<String> called = new CopyOnWriteArrayList<>();
            Pipeline<String, String> screening = Pipeline.<String>builder("screening")
                    .options(options)
                    .parallel(Runnable::run, group -> group
                            .step("score", value -> called.add("score"))
                            .step("flag", value -> called.add("flag"))
                            .when(value -> stubbornly(release))
                            .step("audit", value -> called.add("audit"))
                            .when(value -> called.add("condition of audit")))
                    .build();

            evaluateLate(screening, release);

            assertThat(called).isEmpty();
            assertThat(outcomes(step(writer.single(), "screen").nested())).containsExactly(
                    tuple("score", NOT_RUN), tuple("flag", NOT_RUN), tuple("audit", NOT_RUN));
        }

        /**
         * Runs a pipeline nested in a step of a group whose deadline passes, then releases it and waits for its end.
         */
        void evaluateLate(Pipeline<String, String> nested, CountDownLatch release) throws InterruptedException {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options)
                    .parallel(executor, DEADLINE, group -> group
                            .step("screen", nested))
                    .build();

            pipeline.evaluate("value");
            release.countDown();
            executor.shutdown();
            assertThat(executor.awaitTermination(TIMEOUT, SECONDS)).isTrue();
        }

        /**
         * Holds once released, after waiting as {@link #stubborn(CountDownLatch)} does.
         */
        static boolean stubbornly(CountDownLatch release) throws InterruptedException {
            stubborn(release);
            return true;
        }

        /**
         * Waits for a release, going on waiting once interrupted, as some blocking calls do.
         */
        static void stubborn(CountDownLatch release) throws InterruptedException {
            try {
                release.await(TIMEOUT, SECONDS);
            } catch (InterruptedException ignored) {
                release.await(TIMEOUT, SECONDS);
            }
        }

        @Test
        @DisplayName("Rejects the value at the deadline when the options take a timeout for a rejection")
        void rejectsLateRules() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("checkout")
                    .options(options.toBuilder().rejectOn(TimeoutException.class).build())
                    .parallel(executor, Duration.ofMillis(50), group -> group
                            .rule("fraud", value -> new CountDownLatch(1).await()))
                    .build();

            PipelineResult<String> result = pipeline.evaluate("value");

            assertThat(result).isInstanceOf(PipelineResult.Rejected.class);
            assertThat(result.report().reason()).isEqualTo("The step fraud did not end within 50 ms");
        }

    }

    @Nested
    @DisplayName("Builder")
    class Builder {

        @Test
        @DisplayName("Refuses a missing executor, group function or group")
        void refusesMissing() {
            Pipeline.Builder<String, String> builder = Pipeline.<String>builder("missing").options(options);

            assertThatNullPointerException().isThrownBy(() -> builder.parallel(null, group -> group));
            assertThatNullPointerException().isThrownBy(() -> builder.parallel(executor, null));
            assertThatNullPointerException().isThrownBy(() -> builder.parallel(executor, group -> null));
        }

        @Test
        @DisplayName("Refuses a missing deadline, or one that is not positive")
        void refusesDeadline() {
            Pipeline.Builder<String, String> builder = Pipeline.<String>builder("deadline").options(options);

            assertThatNullPointerException().isThrownBy(() -> builder.parallel(executor, null, group -> group));
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> builder.parallel(executor, Duration.ZERO, group -> group))
                    .withMessage("The timeout of a group must be positive: PT0S");
            assertThatIllegalArgumentException()
                    .isThrownBy(() -> builder.parallel(executor, Duration.ofMillis(-1), group -> group));
        }

        @Test
        @DisplayName("Refuses a blank name for a step of a group, and a condition before any step")
        void refusesInvalidSteps() {
            Pipeline.Builder<String, String> builder = Pipeline.<String>builder("invalid").options(options);

            assertThatIllegalArgumentException().isThrownBy(() -> builder.parallel(executor, group -> group
                    .step(" ", value -> {
                    })));
            assertThatIllegalStateException().isThrownBy(() -> builder.parallel(executor, group -> group
                    .when(value -> true)));
        }

        @Test
        @DisplayName("Leaves a group kept aside unchanged by the steps added after it")
        void isImmutable() {
            AtomicReference<Pipeline.Group<String>> kept = new AtomicReference<>();
            Pipeline<String, String> pipeline = Pipeline.<String>builder("immutable")
                    .options(options)
                    .parallel(executor, group -> {
                        kept.set(group.step("first", value -> {
                        }));
                        return kept.get().step("second", value -> {
                        });
                    })
                    .parallel(executor, group -> kept.get())
                    .build();

            pipeline.run("value");

            assertThat(outcomes(writer.single())).containsExactly(tuple("first", SUCCEEDED),
                    tuple("second", SUCCEEDED), tuple("first", SUCCEEDED));
        }

    }

}
