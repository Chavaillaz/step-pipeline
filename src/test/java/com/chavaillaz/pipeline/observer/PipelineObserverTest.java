package com.chavaillaz.pipeline.observer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import reactor.core.publisher.Mono;

import com.chavaillaz.pipeline.Endless;
import com.chavaillaz.pipeline.LogCapture;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.reactor.ReactorPipeline;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Pipeline observer")
class PipelineObserverTest {

    static final String GUARD = "com.chavaillaz.pipeline.internal.Guard";

    @RegisterExtension
    final LogCapture logs = new LogCapture();

    final RecordingWriter writer = new RecordingWriter();

    @Test
    @DisplayName("Tells each observer about the runs and their steps, opening their scopes in order")
    void observesInOrder() {
        List<String> calls = new CopyOnWriteArrayList<>();
        Pipeline.<String>builder("observed")
                .options(PipelineOptions.builder()
                        .summaryWriter(report -> calls.add("summary"))
                        .observer(new Tracing("first", calls))
                        .observer(new Tracing("second", calls))
                        .build())
                .key(value -> value)
                .step("work", value -> calls.add("work"))
                .build()
                .run("K");

        assertThat(calls).containsExactly(
                "first start observed K", "second start observed K",
                "first open run", "second open run",
                "first start step work 0", "second start step work 0",
                "first open step", "second open step",
                "work",
                "first end step SUCCEEDED", "second end step SUCCEEDED",
                "second close step", "first close step",
                "second close run", "first close run",
                "first open run", "second open run",
                "summary",
                "second close run", "first close run",
                "first end run SUCCEEDED", "second end run SUCCEEDED");
    }

    @Test
    @DisplayName("Closes the scopes of a reactive step for the operators after it, and opens them again for its publisher")
    void leavesReactiveStep() {
        List<String> calls = new CopyOnWriteArrayList<>();
        ReactorPipeline.<String>builder("observed")
                .options(PipelineOptions.builder()
                        .summaryWriter(report -> calls.add("summary"))
                        .observer(new Tracing("first", calls))
                        .observer(new Tracing("second", calls))
                        .build())
                .<String>body((input, run) -> Mono.<String>create(sink -> {
                            sink.success(input);
                            calls.add("publisher");
                        })
                        .transform(run.step("work"))
                        .doOnNext(value -> calls.add("operator")))
                .run("K")
                .block();

        assertThat(calls)
                .containsSequence(
                        "second close step", "first close step",
                        "first end step SUCCEEDED", "second end step SUCCEEDED",
                        "operator")
                .containsSequence(
                        "first open step", "second open step",
                        "publisher",
                        "second close step", "first close step");
    }

    @Test
    @DisplayName("Fails no run when an observer fails to start, logging why")
    void survivesFailingStart() {
        String result = Pipeline.<String>builder("unobserved")
                .options(PipelineOptions.builder()
                        .summaryWriter(writer)
                        .observer(run -> {
                            throw new IllegalStateException("Observer down");
                        })
                        .build())
                .step("work", value -> {
                })
                .build()
                .run("value");

        assertThat(result).isEqualTo("value");
        assertThat(writer.single().outcome()).isEqualTo(Outcome.SUCCEEDED);
        assertThat(logs.single(GUARD).getMessage().getFormattedMessage())
                .isEqualTo("Could not start observing the run of unobserved");
    }

    @Test
    @DisplayName("Fails no run when the observation of a run or a step fails, logging why")
    void survivesFailingObservation() {
        String result = Pipeline.<String>builder("failing")
                .options(PipelineOptions.builder()
                        .summaryWriter(writer)
                        .observer(run -> new Failing())
                        .build())
                .step("work", value -> {
                })
                .build()
                .run("value");

        assertThat(result).isEqualTo("value");
        assertThat(writer.single().outcome()).isEqualTo(Outcome.SUCCEEDED);
        assertThat(logs.events(GUARD))
                .extracting(event -> event.getMessage().getFormattedMessage())
                .contains("Could not make the run current", "Could not start observing the step work",
                        "Could not end the observation of the run");
    }

    @Test
    @DisplayName("Fails no run when its summary or an observer overflows the stack, such as by writing a value")
    void survivesOverflow() {
        List<String> summaries = new CopyOnWriteArrayList<>();
        String result = Pipeline.<String>builder("overflowing")
                .options(PipelineOptions.builder()
                        .summaryWriter(report -> summaries.add(report.toString()))
                        .observer(run -> new Tracing(new Endless().toString(), summaries).start(run))
                        .build())
                .step("work", value -> StepContext.current().attribute("order", new Endless()))
                .build()
                .run("value");

        assertThat(result).isEqualTo("value");
        assertThat(summaries).isEmpty();
        assertThat(logs.events(GUARD))
                .extracting(event -> event.getMessage().getFormattedMessage())
                .containsExactly("Could not start observing the run of overflowing",
                        "Could not write the summary of a run of overflowing");
    }

    @Test
    @DisplayName("Ends the observation of a run whose summary fails with an error the JVM cannot recover from")
    void endsDespiteSummary() {
        List<String> calls = new CopyOnWriteArrayList<>();
        OutOfMemoryError thrown = new OutOfMemoryError("Simulated");
        Pipeline<String, String> pipeline = Pipeline.<String>builder("observed")
                .options(PipelineOptions.builder()
                        .summaryWriter(report -> {
                            throw thrown;
                        })
                        .observer(new Tracing("first", calls))
                        .build())
                .build();

        assertThatThrownBy(() -> pipeline.run("value")).isSameAs(thrown);

        assertThat(calls).last().isEqualTo("first end run SUCCEEDED");
    }

    @Test
    @DisplayName("Fails no step whose subscription cannot take the entries of an observer, keeping the other ones")
    void survivesFailingEntries() {
        Object unhashable = new Object() {
            @Override
            public int hashCode() {
                throw new IllegalStateException("No hash");
            }
        };
        ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("observed")
                .options(PipelineOptions.builder()
                        .summaryWriter(writer)
                        .observer(run -> new Entries(Map.of(unhashable, "value")))
                        .observer(run -> new Entries(Collections.singletonMap("key", null)))
                        .observer(new Tracing("third", new CopyOnWriteArrayList<>()))
                        .build())
                .flatMap("lookup", value -> Mono.deferContextual(context -> Mono.just(context.<String>get("third"))))
                .build();

        assertThat(pipeline.run("value").block()).isEqualTo("lookup");
        assertThat(logs.events(GUARD))
                .extracting(event -> event.getMessage().getFormattedMessage())
                .containsExactly("Could not give the context of the step", "Could not write the context of the step");
    }

    @Test
    @DisplayName("Gives an observer only taking the end of the runs the report of each, the summary still written")
    void observesEndOnly() {
        List<RunReport> reports = new CopyOnWriteArrayList<>();
        Pipeline.<String>builder("observed")
                .options(PipelineOptions.builder()
                        .summaryWriter(writer)
                        .observer(run -> reports::add)
                        .build())
                .step("work", value -> {
                })
                .build()
                .run("value");

        assertThat(reports).singleElement().isSameAs(writer.single());
        assertThat(logs.events(GUARD)).isEmpty();
    }

    @Test
    @DisplayName("Gives a scope doing nothing")
    void givesNoopScope() {
        ObservationScope scope = ObservationScope.noop();

        scope.close();

        assertThat(scope).isNotNull();
    }

    /**
     * Records each call it is given.
     */
    record Tracing(String name, List<String> calls) implements PipelineObserver {

        @Override
        public RunObservation start(RunStart run) {
            calls.add(name + " start " + run.pipeline() + " " + run.key());
            return new RunObservation() {

                @Override
                public StepObservation startStep(StepStart step) {
                    calls.add(name + " start step " + step.name() + " " + step.index());
                    return new StepObservation() {

                        @Override
                        public ObservationScope makeCurrent() {
                            calls.add(name + " open step");
                            return () -> calls.add(name + " close step");
                        }

                        @Override
                        public Map<Object, Object> contextEntries() {
                            return Map.of(name, step.name());
                        }

                        @Override
                        public void end(StepResult result) {
                            calls.add(name + " end step " + result.outcome());
                        }

                    };
                }

                @Override
                public ObservationScope makeCurrent() {
                    calls.add(name + " open run");
                    return () -> calls.add(name + " close run");
                }

                @Override
                public void end(RunReport report) {
                    calls.add(name + " end run " + report.outcome());
                }

            };
        }

    }

    /**
     * An observation giving the same entries for each step.
     */
    record Entries(Map<Object, Object> contextEntries) implements RunObservation, StepObservation {

        @Override
        public StepObservation startStep(StepStart step) {
            return this;
        }

        @Override
        public ObservationScope makeCurrent() {
            return ObservationScope.noop();
        }

        @Override
        public void end(StepResult result) {
            // Only the entries matter
        }

        @Override
        public void end(RunReport report) {
            // Only the entries matter
        }

    }

    /**
     * An observation failing at every call.
     */
    static final class Failing implements RunObservation {

        @Override
        public StepObservation startStep(StepStart step) {
            throw new IllegalStateException("No step");
        }

        @Override
        public ObservationScope makeCurrent() {
            throw new IllegalStateException("No scope");
        }

        @Override
        public void end(RunReport report) {
            throw new IllegalStateException("No end");
        }

    }

}
