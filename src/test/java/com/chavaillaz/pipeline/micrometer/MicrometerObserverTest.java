package com.chavaillaz.pipeline.micrometer;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import io.micrometer.observation.contextpropagation.ObservationThreadLocalAccessor;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.ContextStorage;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.smallrye.mutiny.Uni;
import org.apache.logging.log4j.Level;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Hooks;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import com.chavaillaz.pipeline.Endless;
import com.chavaillaz.pipeline.EndlessException;
import com.chavaillaz.pipeline.LogCapture;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepPredicate;
import com.chavaillaz.pipeline.future.FuturePipeline;
import com.chavaillaz.pipeline.mutiny.MutinyPipeline;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.opentelemetry.OpenTelemetryObserver;
import com.chavaillaz.pipeline.reactor.ReactorPipeline;

@DisplayName("Micrometer observer")
class MicrometerObserverTest {

    @RegisterExtension
    static final OpenTelemetryExtension OTEL = OpenTelemetryExtension.create();

    @RegisterExtension
    final LogCapture logs = new LogCapture();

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

    /**
     * Gives the value of a tag, which metrics carry, its values being few.
     */
    static @Nullable String tag(Observation.Context context, String key) {
        KeyValue low = context.getLowCardinalityKeyValue(key);
        return low != null ? low.getValue() : null;
    }

    /**
     * Gives a value of high cardinality, which only traces carry.
     */
    static @Nullable String detail(Observation.Context context, String key) {
        KeyValue high = context.getHighCardinalityKeyValue(key);
        return high != null ? high.getValue() : null;
    }

    @Test
    @DisplayName("Gives the run an observation, and each step one child of it, tagged by name, step and outcome only")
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
        assertThat(tag(run, "pipeline.name")).isEqualTo("intake");
        assertThat(detail(run, "pipeline.key")).isEqualTo("K-42");
        assertThat(tag(run, "pipeline.key")).isNull();
        assertThat(tag(run, "pipeline.outcome")).isEqualTo("succeeded");
        assertThat(tag(parse, "pipeline.step")).isEqualTo("parse");
        assertThat(tag(parse, "pipeline.outcome")).isEqualTo("succeeded");
        assertThat(detail(parse, "length")).isEqualTo("2");
        assertThat(tag(parse, "length")).isNull();
        assertThat(detail(parse, "missing")).isNull();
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
        List<String> rejectedRun = List.copyOf(recorder.events);
        pipeline.evaluate(1);

        assertThat(rejectedRun).containsExactly("positive:rejected");
        assertThat(recorder.events).containsExactly("positive:rejected");
        assertThat(recorder.stopped("persist").getError()).isSameAs(thrown);
        assertThat(recorder.stopped.stream()
                .filter(context -> "outcomes".equals(context.getContextualName()))
                .map(context -> tag(context, "pipeline.outcome")))
                .containsExactly("rejected", "failed");
        assertThat(recorder.stopped.stream()
                .filter(context -> "outcomes".equals(context.getContextualName()))
                .map(Observation.Context::getError))
                .containsExactly(null, thrown);
    }

    @Test
    @DisplayName("Ends the observations of a step and of its run whose values cannot be written as text")
    void survivesEndlessValues() {
        Object missing = new Object() {
            @Override
            public String toString() {
                return null;
            }
        };
        Pipeline.<String>builder("endless")
                .options(options(MicrometerObserver.of(registry)))
                .body((input, run) -> {
                    run.attribute("order", missing);
                    return run.step("lookup", () -> {
                        StepContext.current().attribute("customer", new Endless());
                        return input;
                    });
                })
                .run("value");

        assertThat(detail(recorder.stopped("lookup"), "customer")).isEqualTo("<StackOverflowError>");
        assertThat(detail(recorder.stopped("endless"), "order")).isEqualTo("null");
    }

    @Test
    @DisplayName("Ends the observations of a step and of its run failing with an exception their handler cannot read")
    void survivesEndlessException() {
        ErrorReader reader = new ErrorReader(new ArrayList<>());
        registry.observationConfig().observationHandler(reader);
        Pipeline.<String>builder("unreadable")
                .options(options(MicrometerObserver.of(registry)))
                .step("persist", value -> {
                    throw new EndlessException();
                })
                .build()
                .evaluate("value");

        assertThat(reader.errors()).containsExactly("java.lang.Throwable: EndlessException",
                "java.lang.Throwable: EndlessException");
        assertThat(recorder.stopped("persist").getError()).isInstanceOf(EndlessException.class);
        assertThat(recorder.stopped("unreadable").getError()).isInstanceOf(EndlessException.class);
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

    @ParameterizedTest(name = "Left out by the registry: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Makes the observation of the run current in its steps when they are left out, whatever their thread")
    void makesRunCurrent(boolean byRegistry) {
        registry.observationConfig().observationPredicate(
                (name, context) -> !byRegistry || !name.equals(MicrometerObserver.STEP_OBSERVATION));
        PipelineOptions options = options(MicrometerObserver.builder(registry).stepObservations(byRegistry).build());
        List<String> current = new CopyOnWriteArrayList<>();
        Runnable call = () -> current.add(currentName());

        Observation.createNotStarted("server", registry).observe(() -> {
            try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
                Pipeline.<String>builder("parallel")
                        .options(options)
                        .parallel(executor, group -> group.step("work", value -> call.run()))
                        .build()
                        .run("value");
            }
            CompletableFuture<Void> late = new CompletableFuture<>();
            CompletableFuture<String> future = FuturePipeline.<String>builder("future")
                    .options(options)
                    .step("wait", value -> late)
                    .step("work", value -> {
                        call.run();
                        return CompletableFuture.completedFuture(null);
                    })
                    .build()
                    .run("value");
            late.complete(null);
            future.join();
            ReactorPipeline.<String>builder("reactor")
                    .options(options)
                    .step("work", value -> Mono.fromRunnable(call))
                    .build()
                    .run("value")
                    .block();
            MutinyPipeline.<String>builder("mutiny")
                    .options(options)
                    .step("work", value -> Uni.createFrom().voidItem().invoke(call))
                    .build()
                    .run("value")
                    .await().indefinitely();
            call.run();
        });

        assertThat(current).containsExactly("parallel", "future", "reactor", "mutiny", "server");
        assertThat(registry.getCurrentObservationScope()).isNull();
    }

    @ParameterizedTest(name = "Observations of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Makes the observation of an asynchronous run current in its conditions, whatever their thread")
    void makesRunCurrentInConditions(boolean stepObservations) {
        PipelineOptions options =
                options(MicrometerObserver.builder(registry).stepObservations(stepObservations).build());
        List<String> current = new CopyOnWriteArrayList<>();
        StepPredicate<String> condition = value -> current.add(currentName());

        Observation.createNotStarted("server", registry).observe(() -> {
            CompletableFuture<Void> late = new CompletableFuture<>();
            CompletableFuture<String> future = FuturePipeline.<String>builder("future")
                    .options(options)
                    .step("wait", value -> late).when(condition)
                    .step("work", value -> CompletableFuture.completedFuture(null)).when(condition)
                    .build()
                    .run("value");
            late.complete(null);
            future.join();
            ReactorPipeline.<String>builder("reactor")
                    .options(options)
                    .step("wait", value -> Mono.empty()).when(condition)
                    .step("work", value -> Mono.empty()).when(condition)
                    .build()
                    .run("value")
                    .block();
            MutinyPipeline.<String>builder("mutiny")
                    .options(options)
                    .step("wait", value -> Uni.createFrom().voidItem()).when(condition)
                    .step("work", value -> Uni.createFrom().voidItem()).when(condition)
                    .build()
                    .run("value")
                    .await().indefinitely();
            current.add(currentName());
        });

        assertThat(current).containsExactly("future", "future", "reactor", "reactor", "mutiny", "mutiny", "server");
        assertThat(registry.getCurrentObservationScope()).isNull();
    }

    @Test
    @DisplayName("Leaves a step without an observation within the span another observer gives it after its condition")
    void leavesSpanAfterCondition() {
        registry.observationConfig().observationHandler(new Bridge());
        AtomicReference<Span> current = new AtomicReference<>();
        FuturePipeline<String, String> pipeline = FuturePipeline.<String>builder("intake")
                .options(PipelineOptions.builder()
                        .summaryWriter(report -> {
                        })
                        .observer(OpenTelemetryObserver.of(OTEL.getOpenTelemetry()))
                        .observer(MicrometerObserver.builder(registry).stepObservations(false).build())
                        .build())
                .step("work", value -> {
                    current.set(Span.current());
                    return CompletableFuture.completedFuture(null);
                }).when(value -> true)
                .build();

        pipeline.run("value").join();

        assertThat(OTEL.getSpans())
                .filteredOn(span -> span.getSpanId().equals(current.get().getSpanContext().getSpanId()))
                .extracting(SpanData::getName)
                .containsExactly("work");
    }

    @Test
    @DisplayName("Leaves the observation around a run current in all its code when the registry observes no run")
    void leavesObservationAround() {
        registry.observationConfig().observationPredicate((name, context) -> name.equals("server"));
        PipelineOptions options = options(MicrometerObserver.builder(registry).stepObservations(false).build());
        List<String> current = new CopyOnWriteArrayList<>();
        Runnable call = () -> current.add(currentName());
        StepPredicate<String> condition = value -> current.add(currentName());

        Observation.createNotStarted("server", registry).observe(() -> {
            Pipeline.<String>builder("blocking")
                    .options(options)
                    .step("work", value -> call.run()).when(condition)
                    .build()
                    .run("value");
            ReactorPipeline.<String>builder("reactor")
                    .options(options)
                    .step("work", value -> Mono.fromRunnable(call)).when(condition)
                    .build()
                    .run("value")
                    .block();
        });

        assertThat(current).containsExactly("server", "server", "server", "server");
    }

    @Test
    @DisplayName("Leaves a step without an observation within the one its body opened around it")
    void leavesObservationOfBody() {
        List<String> current = new ArrayList<>();
        Runnable call = () -> current.add(currentName());

        Pipeline.<String>builder("intake")
                .options(options(MicrometerObserver.builder(registry).stepObservations(false).build()))
                .body((input, run) -> {
                    Observation.createNotStarted("batch", registry).observe(() -> run.step("save", call::run));
                    run.step("notify", call::run);
                    return input;
                })
                .run("value");

        assertThat(current).containsExactly("batch", "intake");
        assertThat(registry.getCurrentObservationScope()).isNull();
    }

    @Test
    @DisplayName("Gives the observation of a run the attributes of the run, as values of high cardinality")
    void putsRunAttributes() {
        Pipeline.<String>builder("intake")
                .options(options(MicrometerObserver.of(registry)))
                .body((input, run) -> {
                    run.attribute("source", "queue");
                    return input;
                })
                .run("42");

        assertThat(detail(recorder.stopped("intake"), "source")).isEqualTo("queue");
    }

    @ParameterizedTest(name = "Observations of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Makes the observation of a step current for the callbacks of its publisher through Reactor")
    void propagatesThroughReactor(boolean stepObservations) {
        ObservationThreadLocalAccessor accessor = ObservationThreadLocalAccessor.getInstance();
        ObservationRegistry global = accessor.getObservationRegistry();
        accessor.setObservationRegistry(registry);
        Hooks.enableAutomaticContextPropagation();
        try {
            AtomicReference<Observation> current = new AtomicReference<>();
            AtomicReference<Observation> carried = new AtomicReference<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .options(options(MicrometerObserver.builder(registry).stepObservations(stepObservations).build()))
                    .flatMap("call", value -> Mono.deferContextual(Mono::just)
                            .publishOn(Schedulers.parallel())
                            .doOnNext(context -> {
                                current.set(registry.getCurrentObservation());
                                carried.set(context.getOrDefault(ObservationThreadLocalAccessor.KEY, null));
                            })
                            .thenReturn(value))
                    .build();

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

            assertThat(current.get()).isNotNull();
            assertThat(current.get().getContextView())
                    .isSameAs(recorder.stopped(stepObservations ? "call" : "reactive"));
            assertThat(carried.get()).isSameAs(current.get());
            assertThat(MicrometerObserver.CONTEXT_KEY).isEqualTo(ObservationThreadLocalAccessor.KEY);
        } finally {
            Hooks.disableAutomaticContextPropagation();
            accessor.setObservationRegistry(global);
        }
    }

    @Test
    @DisplayName("Leaves no observation on the thread of steps emitting at once through Reactor, without any warning")
    void leavesNoObservationBehind() {
        ObservationThreadLocalAccessor accessor = ObservationThreadLocalAccessor.getInstance();
        ObservationRegistry global = accessor.getObservationRegistry();
        accessor.setObservationRegistry(registry);
        Hooks.enableAutomaticContextPropagation();
        try {
            ReactorPipeline<String, String> nested = ReactorPipeline.<String>builder("nested")
                    .options(options(MicrometerObserver.of(registry)))
                    .map("trim", String::trim)
                    .flatMap("lookup", value -> Mono.<String>create(sink -> Observation
                            .createNotStarted("call", registry)
                            .observe(() -> sink.success(value))))
                    .build();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .options(options(MicrometerObserver.of(registry)))
                    .pipeline("validate", nested)
                    .step("persist", value -> Mono.empty())
                    .build();

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

            assertThat(registry.getCurrentObservationScope()).isNull();
            assertThat(logs.events(ObservationThreadLocalAccessor.class.getName()))
                    .filteredOn(event -> event.getLevel().isMoreSpecificThan(Level.WARN))
                    .isEmpty();
        } finally {
            Hooks.disableAutomaticContextPropagation();
            accessor.setObservationRegistry(global);
        }
    }

    @ParameterizedTest(name = "OpenTelemetry observer first: {0}")
    @ValueSource(booleans = {false, true})
    @DisplayName("Gives back the span of a server once a call emits within a span of its own, observed or not")
    void givesBackSpan(boolean openTelemetryFirst) {
        registry.observationConfig().observationHandler(new Bridge());
        List<PipelineObserver> observers = new ArrayList<>(List.of(MicrometerObserver.of(registry)));
        observers.add(openTelemetryFirst ? 0 : 1, OpenTelemetryObserver.of(OTEL.getOpenTelemetry()));
        PipelineOptions.Builder options = PipelineOptions.builder().summaryWriter(report -> {
        });
        observers.forEach(options::observer);
        List<Span> after = new CopyOnWriteArrayList<>();
        ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                .options(options.build())
                .body((input, run) -> Mono.<String>create(sink -> Observation
                                .createNotStarted("call", registry)
                                .observe(() -> sink.success(input)))
                        .transform(run.step("observed"))
                        .doOnNext(value -> after.add(Span.current()))
                        .flatMap(value -> Mono.<String>create(sink -> within("call", () -> sink.success(value)))
                                .transform(run.step("traced")))
                        .doOnNext(value -> after.add(Span.current())));

        Span server = within("server", () -> {
            pipeline.run("value").block();
            after.add(Span.current());
        });

        assertThat(after).containsExactly(server, server, server);
        assertThat(Span.current()).isSameAs(Span.getInvalid());
        assertThat(registry.getCurrentObservationScope()).isNull();
    }

    @Test
    @DisplayName("Gives back the observation around a step, if any, once a call emits within one of its own")
    void givesBackObservation() {
        List<String> after = new ArrayList<>();
        ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                .options(options(MicrometerObserver.of(registry)))
                .body((input, run) -> Mono.<String>create(sink -> Observation
                                .createNotStarted("call", registry)
                                .observe(() -> sink.success(input)))
                        .transform(run.step("lookup"))
                        .doOnNext(value -> after.add(currentName())));

        Observation.createNotStarted("server", registry).observe(() -> pipeline.run("value").block());
        pipeline.run("value").block();

        // Micrometer gives the name null to the observation standing for none
        assertThat(after).containsExactly("server", "null");
        assertThat(registry.getCurrentObservationScope()).isNull();
    }

    @Test
    @DisplayName("Leaves no span on the thread when the context around a step cannot be made current again")
    void leavesNoSpanWithoutContext() {
        registry.observationConfig().observationHandler(new Bridge());
        ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                .options(options(MicrometerObserver.of(registry)))
                .flatMap("lookup", value -> Mono.<String>create(sink -> Observation
                        .createNotStarted("call", registry)
                        .observe(() -> sink.success(value))))
                .build();

        Context refused = new Refused();
        Scope scope = ContextStorage.get().attach(refused);
        try {
            assertThat(pipeline.run("value").block()).isEqualTo("value");
            assertThat(Context.current()).isSameAs(refused);
        } finally {
            scope.close();
        }
    }

    /**
     * Gives the name of the observation current on this thread, that of what it runs for the ones of a pipeline.
     */
    String currentName() {
        Observation current = registry.getCurrentObservation();
        if (current == null) {
            return "none";
        }
        String name = current.getContextView().getContextualName();
        return name != null ? name : current.getContextView().getName();
    }

    /**
     * Runs code within a span the registry knows nothing of.
     */
    static Span within(String name, Runnable code) {
        Span span = OTEL.getOpenTelemetry().getTracer("test").spanBuilder(name).startSpan();
        Scope scope = span.makeCurrent();
        try {
            code.run();
        } finally {
            scope.close();
            span.end();
        }
        return span;
    }

    /**
     * Reads the error of an observation as text, as a tracing bridge does for its span.
     */
    record ErrorReader(List<String> errors) implements ObservationHandler<Observation.Context> {

        @Override
        public void onError(Observation.Context context) {
            errors.add(String.valueOf(context.getError()));
        }

        @Override
        public boolean supportsContext(Observation.Context context) {
            return true;
        }

    }

    /**
     * A context that nothing makes current again, as the storage an application brings may refuse one.
     */
    record Refused() implements Context {

        @Override
        public <V> @Nullable V get(ContextKey<V> key) {
            return Context.root().get(key);
        }

        @Override
        public <V> Context with(ContextKey<V> key, V value) {
            return Context.root().with(key, value);
        }

        @Override
        public Scope makeCurrent() {
            throw new IllegalStateException("Refused");
        }

    }

    /**
     * Makes a span current with each observation, as a tracing bridge to OpenTelemetry does.
     */
    static final class Bridge implements ObservationHandler<Observation.Context> {

        private final Map<Observation.Context, Deque<Scope>> scopes = new ConcurrentHashMap<>();

        @Override
        public void onStart(Observation.Context context) {
            context.put(Span.class, OTEL.getOpenTelemetry().getTracer("bridge")
                    .spanBuilder(context.getName())
                    .startSpan());
        }

        @Override
        public void onScopeOpened(Observation.Context context) {
            // An observation doing nothing never starts, and leaves no span current
            Span span = context.getOrDefault(Span.class, Span.getInvalid());
            scopes.computeIfAbsent(context, key -> new ArrayDeque<>())
                    .push(Context.current().with(span).makeCurrent());
        }

        @Override
        public void onScopeClosed(Observation.Context context) {
            scopes.get(context).pop().close();
        }

        @Override
        public void onStop(Observation.Context context) {
            context.<Span>getRequired(Span.class).end();
        }

        @Override
        public boolean supportsContext(Observation.Context context) {
            return true;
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
