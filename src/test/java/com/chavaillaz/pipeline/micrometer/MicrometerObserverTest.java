package com.chavaillaz.pipeline.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.contextpropagation.ObservationThreadLocalAccessor;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.reactor.ReactorPipeline;

@DisplayName("Micrometer observer")
class MicrometerObserverTest {

    final Recorder recorder = new Recorder();
    final ObservationRegistry registry = ObservationRegistry.create();

    {
        registry.observationConfig().observationHandler(recorder);
    }

    PipelineOptions options(MicrometerObserver observer) {
        return PipelineOptions.builder()
                .summaryWriter(report -> {
                })
                .observer(observer)
                .build();
    }

    static @Nullable String value(Observation.Context context, String key) {
        KeyValue low = context.getLowCardinalityKeyValue(key);
        if (low != null) {
            return low.getValue();
        }
        KeyValue high = context.getHighCardinalityKeyValue(key);
        return high != null ? high.getValue() : null;
    }

    @Test
    @DisplayName("Gives the run an observation, and each step one child of it, named after them")
    void givesObservations() {
        Pipeline.<String>builder("intake")
                .options(options(MicrometerObserver.of(registry)))
                .key(value -> "K-" + value)
                .map("parse", value -> {
                    StepContext.current().attribute("length", value.length()).attribute("missing", null);
                    return Integer.parseInt(value);
                })
                .build()
                .run("42");

        Observation.Context parse = recorder.stopped("parse");
        Observation.Context run = recorder.stopped("intake");
        assertThat(parse.getName()).isEqualTo(MicrometerObserver.STEP_OBSERVATION);
        assertThat(run.getName()).isEqualTo(MicrometerObserver.RUN_OBSERVATION);
        assertThat(parse.getParentObservation()).isNotNull();
        assertThat(parse.getParentObservation().getContextView()).isSameAs(run);
        assertThat(value(run, "pipeline.name")).isEqualTo("intake");
        assertThat(value(run, "pipeline.key")).isEqualTo("K-42");
        assertThat(value(run, "pipeline.outcome")).isEqualTo("succeeded");
        assertThat(value(parse, "pipeline.step")).isEqualTo("parse");
        assertThat(value(parse, "pipeline.outcome")).isEqualTo("succeeded");
        assertThat(value(parse, "length")).isEqualTo("2");
        assertThat(value(parse, "missing")).isNull();
    }

    @Test
    @DisplayName("Gives a failure to its observation as its error, and signals a rejection with an event")
    void marksOutcomes() {
        IllegalStateException thrown = new IllegalStateException("Database down");
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("outcomes")
                .options(options(MicrometerObserver.of(registry)))
                .check("positive", value -> value > 0, "must be positive")
                .step("persist", value -> {
                    throw thrown;
                })
                .build();

        pipeline.evaluate(-1);
        pipeline.evaluate(1);

        assertThat(recorder.events).containsExactly("positive:rejected");
        assertThat(recorder.stopped("persist").getError()).isSameAs(thrown);
        assertThat(recorder.stopped.stream()
                .filter(context -> "outcomes".equals(context.getContextualName()))
                .map(context -> value(context, "pipeline.outcome")))
                .containsExactly("rejected", "failed");
        assertThat(recorder.stopped.stream()
                .filter(context -> "outcomes".equals(context.getContextualName()))
                .map(Observation.Context::getError))
                .containsExactly(null, thrown);
    }

    @Test
    @DisplayName("Makes the observation of a step current while it runs")
    void makesCurrent() {
        AtomicReference<Observation> current = new AtomicReference<>();
        Pipeline.<String>builder("current")
                .options(options(MicrometerObserver.of(registry)))
                .step("work", value -> current.set(registry.getCurrentObservation()))
                .build()
                .run("value");

        assertThat(current.get()).isNotNull();
        assertThat(current.get().getContextView()).isSameAs(recorder.stopped("work"));
    }

    @Test
    @DisplayName("Makes the observation of a step of a parallel group current on its thread, as a child of the run")
    void makesParallelCurrent() throws Exception {
        AtomicReference<Observation> current = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Pipeline.<String>builder("parallel")
                    .options(options(MicrometerObserver.of(registry)))
                    .parallel(executor, group -> group
                            .step("work", value -> current.set(registry.getCurrentObservation())))
                    .build()
                    .run("value");

            assertThat(executor.submit(registry::getCurrentObservation).get()).isNull();
        }

        assertThat(current.get()).isNotNull();
        assertThat(current.get().getContextView()).isSameAs(recorder.stopped("work"));
        assertThat(recorder.stopped("work").getParentObservation().getContextView())
                .isSameAs(recorder.stopped("parallel"));
    }

    @Test
    @DisplayName("Observes only the runs when the steps are left out")
    void observesRunsOnly() {
        Pipeline.<String>builder("runs")
                .options(options(MicrometerObserver.builder(registry).stepObservations(false).build()))
                .step("work", value -> {
                })
                .build()
                .run("value");

        assertThat(recorder.stopped).extracting(Observation.Context::getContextualName).containsExactly("runs");
    }

    @Test
    @DisplayName("Makes the observation of a step current for the callbacks of its publisher through Reactor")
    void propagatesThroughReactor() {
        ObservationThreadLocalAccessor.getInstance().setObservationRegistry(registry);
        Hooks.enableAutomaticContextPropagation();
        try {
            AtomicReference<Observation> current = new AtomicReference<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .options(options(MicrometerObserver.of(registry)))
                    .flatMap("call", value -> Mono.just(value)
                            .publishOn(Schedulers.parallel())
                            .doOnNext(found -> current.set(registry.getCurrentObservation())))
                    .build();

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

            assertThat(current.get()).isNotNull();
            assertThat(current.get().getContextView()).isSameAs(recorder.stopped("call"));
            assertThat(MicrometerObserver.CONTEXT_KEY).isEqualTo(ObservationThreadLocalAccessor.KEY);
        } finally {
            Hooks.disableAutomaticContextPropagation();
        }
    }

    /**
     * Keeps the contexts of the observations stopped, and the events signalled.
     */
    static final class Recorder implements ObservationHandler<Observation.Context> {

        final List<Observation.Context> stopped = new CopyOnWriteArrayList<>();
        final List<String> events = new CopyOnWriteArrayList<>();

        @Override
        public void onStop(Observation.Context context) {
            stopped.add(context);
        }

        @Override
        public void onEvent(Observation.Event event, Observation.Context context) {
            events.add(context.getContextualName() + ":" + event.getName());
        }

        @Override
        public boolean supportsContext(Observation.Context context) {
            return true;
        }

        Observation.Context stopped(String contextualName) {
            return stopped.stream()
                    .filter(context -> contextualName.equals(context.getContextualName()))
                    .findFirst()
                    .orElseThrow(() -> new AssertionError("No observation " + contextualName));
        }

    }

}
