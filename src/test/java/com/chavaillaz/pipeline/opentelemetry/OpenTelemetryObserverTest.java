package com.chavaillaz.pipeline.opentelemetry;

import static io.opentelemetry.api.common.AttributeKey.booleanKey;
import static io.opentelemetry.api.common.AttributeKey.doubleKey;
import static io.opentelemetry.api.common.AttributeKey.longKey;
import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

import io.opentelemetry.api.baggage.Baggage;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.instrumentation.reactor.v3_1.ContextPropagationOperator;
import io.opentelemetry.sdk.metrics.data.HistogramPointData;
import io.opentelemetry.sdk.metrics.data.MetricData;
import io.opentelemetry.sdk.testing.junit5.OpenTelemetryExtension;
import io.opentelemetry.sdk.trace.data.EventData;
import io.opentelemetry.sdk.trace.data.SpanData;
import io.smallrye.mutiny.Uni;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import com.chavaillaz.pipeline.Endless;
import com.chavaillaz.pipeline.EndlessException;
import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepPredicate;
import com.chavaillaz.pipeline.future.FuturePipeline;
import com.chavaillaz.pipeline.mutiny.MutinyPipeline;
import com.chavaillaz.pipeline.reactor.ReactorPipeline;

@DisplayName("OpenTelemetry observer")
class OpenTelemetryObserverTest {

    @RegisterExtension
    static final OpenTelemetryExtension OTEL = OpenTelemetryExtension.create();

    static PipelineOptions options(OpenTelemetryObserver observer) {
        return PipelineOptions.builder()
                .summaryWriter(report -> {
                })
                .observer(observer)
                .build();
    }

    static SpanData span(String name) {
        return OTEL.getSpans().stream()
                .filter(span -> span.getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No span " + name + " in " + OTEL.getSpans()));
    }

    static Tracer tracer() {
        return OTEL.getOpenTelemetry().getTracer("test");
    }

    /**
     * Answers within the span of a call, as an instrumented client does, which goes on within it afterward.
     */
    static void call(Runnable answer) {
        Span span = tracer().spanBuilder("call").startSpan();
        Scope scope = span.makeCurrent();
        try {
            answer.run();
            span.setAttribute("current", Span.current() == span);
        } finally {
            scope.close();
            span.end();
        }
    }

    /**
     * Gives the span current on a thread once it ran a pipeline.
     */
    static SpanContext spanLeftBy(Runnable run) throws Exception {
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            executor.submit(run).get();
            return executor.submit(() -> Span.current().getSpanContext()).get();
        }
    }

    /**
     * Created within each test: the extension resets the meters before it, which instruments created earlier miss.
     */
    static OpenTelemetryObserver observer() {
        return OpenTelemetryObserver.of(OTEL.getOpenTelemetry());
    }

    @Test
    @DisplayName("Gives the run a span, and each step a span child of it, named after them")
    void givesSpans() {
        Pipeline.<String>builder("intake")
                .options(options(observer()))
                .key(value -> "K-" + value)
                .map("parse", value -> {
                    StepContext.current().attribute("length", value.length())
                            .attribute("ratio", 0.5)
                            .attribute("valid", true)
                            .attribute("source", new StringBuilder("queue"))
                            .attribute("missing", null)
                            .attribute("small", (short) 3);
                    return Integer.parseInt(value);
                })
                .step("persist", value -> {
                })
                .build()
                .run("42");

        SpanData run = span("intake");
        SpanData parse = span("parse");
        SpanData persist = span("persist");
        assertThat(run.getParentSpanContext().isValid()).isFalse();
        assertThat(parse.getParentSpanId()).isEqualTo(run.getSpanId());
        assertThat(persist.getParentSpanId()).isEqualTo(run.getSpanId());
        assertThat(run.getAttributes().get(stringKey("pipeline.name"))).isEqualTo("intake");
        assertThat(run.getAttributes().get(stringKey("pipeline.key"))).isEqualTo("K-42");
        assertThat(run.getAttributes().get(stringKey("pipeline.outcome"))).isEqualTo("succeeded");
        assertThat(parse.getAttributes().get(stringKey("pipeline.step"))).isEqualTo("parse");
        assertThat(parse.getAttributes().get(stringKey("pipeline.outcome"))).isEqualTo("succeeded");
        assertThat(parse.getAttributes().get(longKey("length"))).isEqualTo(2L);
        assertThat(parse.getAttributes().get(doubleKey("ratio"))).isEqualTo(0.5);
        assertThat(parse.getAttributes().get(booleanKey("valid"))).isTrue();
        assertThat(parse.getAttributes().get(stringKey("source"))).isEqualTo("queue");
        assertThat(parse.getAttributes().get(longKey("small"))).isEqualTo(3L);
        assertThat(parse.getStatus().getStatusCode()).isEqualTo(StatusCode.UNSET);
    }

    @Test
    @DisplayName("Makes the run a child of the span current when it starts, and its steps current while they run")
    void makesCurrent() {
        AtomicReference<SpanContext> inStep = new AtomicReference<>();
        AtomicReference<SpanContext> inSummary = new AtomicReference<>();
        Pipeline<String, String> pipeline = Pipeline.<String>builder("current")
                .options(PipelineOptions.builder()
                        .observer(observer())
                        .summaryWriter(report -> inSummary.set(Span.current().getSpanContext()))
                        .build())
                .step("work", value -> inStep.set(Span.current().getSpanContext()))
                .build();
        Span parent = tracer().spanBuilder("parent").startSpan();

        Scope scope = parent.makeCurrent();
        try {
            pipeline.run("value");
        } finally {
            scope.close();
            parent.end();
        }

        assertThat(span("current").getParentSpanId()).isEqualTo(parent.getSpanContext().getSpanId());
        assertThat(inStep.get()).isEqualTo(span("work").getSpanContext());
        assertThat(inSummary.get()).isEqualTo(span("current").getSpanContext());
    }

    @Test
    @DisplayName("Makes the span of a step of a parallel group current on its thread, as a child of the run")
    void makesParallelCurrent() throws Exception {
        AtomicReference<SpanContext> inStep = new AtomicReference<>();
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            Pipeline.<String>builder("parallel")
                    .options(options(observer()))
                    .parallel(executor, group -> group
                            .step("work", value -> inStep.set(Span.current().getSpanContext())))
                    .build()
                    .run("value");

            assertThat(executor.submit(() -> Span.current().getSpanContext().isValid()).get()).isFalse();
        }

        assertThat(inStep.get()).isEqualTo(span("work").getSpanContext());
        assertThat(span("work").getParentSpanId()).isEqualTo(span("parallel").getSpanId());
    }

    @ParameterizedTest(name = "Spans of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Keeps within a step what its body put in the context around it, its span staying a child of the run")
    void keepsContextOfBody(boolean stepSpans) {
        List<String> tenants = new ArrayList<>();
        Runnable call = () -> {
            tenants.add(String.valueOf(Baggage.current().getEntryValue("tenant")));
            tracer().spanBuilder("call " + tenants.size()).startSpan().end();
        };
        Pipeline.<String>builder("intake")
                .options(options(OpenTelemetryObserver.builder(OTEL.getOpenTelemetry()).stepSpans(stepSpans).build()))
                .body((input, run) -> {
                    Span batch = tracer().spanBuilder("batch").startSpan();
                    Context.current().with(batch).with(Baggage.builder().put("tenant", "acme").build())
                            .wrap(() -> run.step("save", call::run))
                            .run();
                    batch.end();
                    run.step("notify", call::run);
                    return input;
                })
                .run("value");

        assertThat(tenants).containsExactly("acme", "null");
        assertThat(span("call 1").getParentSpanId()).isEqualTo(span(stepSpans ? "save" : "batch").getSpanId());
        assertThat(span("call 2").getParentSpanId()).isEqualTo(span(stepSpans ? "notify" : "intake").getSpanId());
        if (stepSpans) {
            assertThat(span("save").getParentSpanId()).isEqualTo(span("intake").getSpanId());
        }
    }

    @Test
    @DisplayName("Makes the run of a nested pipeline a child of its step, and its steps children of that run")
    void nestsRun() {
        Pipeline<String, String> validation = Pipeline.<String>builder("validation")
                .options(options(observer()))
                .step("format", value -> {
                })
                .build();
        Pipeline.<String>builder("intake")
                .options(options(observer()))
                .pipeline("validate", validation)
                .build()
                .run("value");

        assertThat(span("validation").getParentSpanId()).isEqualTo(span("validate").getSpanId());
        assertThat(span("format").getParentSpanId()).isEqualTo(span("validation").getSpanId());
        assertThat(span("validate").getParentSpanId()).isEqualTo(span("intake").getSpanId());
    }

    @Test
    @DisplayName("Leaves the status of a rejected step unset, with an event giving its reason")
    void marksRejection() {
        Pipeline.<Integer>builder("checks")
                .options(options(observer()))
                .check("positive", value -> value > 0, "must be positive")
                .build()
                .evaluate(-1);

        SpanData check = span("positive");
        assertThat(check.getStatus().getStatusCode()).isEqualTo(StatusCode.UNSET);
        assertThat(check.getAttributes().get(stringKey("pipeline.outcome"))).isEqualTo("rejected");
        assertThat(check.getEvents()).extracting(EventData::getName).containsExactly("pipeline.rejected");
        assertThat(check.getEvents().getFirst().getAttributes().get(stringKey("pipeline.reason")))
                .isEqualTo("must be positive");
        SpanData run = span("checks");
        assertThat(run.getStatus().getStatusCode()).isEqualTo(StatusCode.UNSET);
        assertThat(run.getAttributes().get(stringKey("pipeline.reason"))).isEqualTo("must be positive");
    }

    @Test
    @DisplayName("Ends the spans of a step and of its run whose values cannot be written as text")
    void survivesEndlessValues() {
        Pipeline.<String>builder("endless")
                .options(options(observer()))
                .body((input, run) -> {
                    run.attribute("order", new Endless());
                    return run.step("lookup", () -> {
                        StepContext.current().attribute("customer", new Endless());
                        return input;
                    });
                })
                .run("value");

        assertThat(span("lookup").getAttributes().get(stringKey("customer"))).isEqualTo("<StackOverflowError>");
        assertThat(span("endless").getAttributes().get(stringKey("order"))).isEqualTo("<StackOverflowError>");
    }

    @Test
    @DisplayName("Records the exception of a failed step on its span, both statuses being errors")
    void marksFailure() {
        Pipeline.<String>builder("failing")
                .options(options(observer()))
                .step("persist", value -> {
                    throw new IllegalStateException("Database down");
                })
                .build()
                .evaluate("value");

        SpanData step = span("persist");
        SpanData run = span("failing");
        assertThat(step.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(step.getStatus().getDescription()).isEqualTo("IllegalStateException: Database down");
        assertThat(step.getEvents()).extracting(EventData::getName).containsExactly("exception");
        assertThat(run.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(run.getEvents()).isEmpty();
    }

    @Test
    @DisplayName("Records the exception on the span of the run failing outside of its steps")
    void marksRunFailure() {
        Pipeline.<String>builder("outside")
                .options(options(observer()))
                .body((input, run) -> {
                    run.attribute("source", "queue");
                    throw new IllegalStateException("Between steps");
                })
                .evaluate("value");

        SpanData run = span("outside");
        assertThat(run.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
        assertThat(run.getEvents()).extracting(EventData::getName).containsExactly("exception");
        assertThat(run.getAttributes().get(stringKey("source"))).isEqualTo("queue");
    }

    @Test
    @DisplayName("Ends the spans of a step and of its run failing with an exception that cannot be read")
    void survivesEndlessException() {
        Pipeline.<String>builder("unreadable")
                .options(options(observer()))
                .body((input, run) -> {
                    assertThatThrownBy(() -> run.step("persist", () -> {
                        throw new EndlessException();
                    })).isInstanceOf(EndlessException.class);
                    throw new EndlessException();
                })
                .evaluate("value");

        assertThat(List.of(span("persist"), span("unreadable"))).allSatisfy(span -> {
            assertThat(span.getStatus().getStatusCode()).isEqualTo(StatusCode.ERROR);
            assertThat(span.getStatus().getDescription()).isEqualTo("EndlessException");
            assertThat(span.getEvents()).singleElement()
                    .extracting(event -> event.getAttributes().get(stringKey("exception.message")))
                    .isEqualTo("EndlessException");
        });
    }

    @Test
    @DisplayName("Records on the span of the run an exception wrapping the one of its step, on the span of the step")
    void marksWrappingFailure() {
        Pipeline.<String>builder("wrapping")
                .options(options(observer()))
                .body((input, run) -> {
                    try {
                        return run.step("call", () -> {
                            throw new IllegalStateException("Timeout");
                        });
                    } catch (IllegalStateException error) {
                        throw new IllegalArgumentException("Call failed", error);
                    }
                })
                .evaluate("value");

        assertThat(span("call").getEvents()).singleElement()
                .extracting(event -> event.getAttributes().get(stringKey("exception.type")))
                .isEqualTo(IllegalStateException.class.getName());
        assertThat(span("wrapping").getEvents()).singleElement()
                .extracting(event -> event.getAttributes().get(stringKey("exception.type")))
                .isEqualTo(IllegalArgumentException.class.getName());
    }

    @Test
    @DisplayName("Records the steps as events of the span of the run when they have no span of their own")
    void recordsEvents() {
        OpenTelemetryObserver events = OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                .stepSpans(false)
                .build();
        Pipeline.<Integer>builder("events")
                .options(options(events))
                .step("first", value -> {
                })
                .check("positive", value -> value > 0, "must be positive")
                .build()
                .evaluate(-1);

        assertThat(OTEL.getSpans()).extracting(SpanData::getName).containsExactly("events");
        List<EventData> recorded = span("events").getEvents();
        assertThat(recorded).extracting(EventData::getName).containsExactly("first", "positive");
        assertThat(recorded.get(1).getAttributes().get(stringKey("pipeline.reason"))).isEqualTo("must be positive");
        assertThat(recorded.get(0).getAttributes().get(stringKey("pipeline.outcome"))).isEqualTo("succeeded");
    }

    @Test
    @DisplayName("Gives the event of a step the attributes it recorded, as its span would carry them")
    void recordsEventAttributes() {
        OpenTelemetryObserver events = OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                .stepSpans(false)
                .build();
        Pipeline.<String>builder("events")
                .options(options(events))
                .step("parse", value -> StepContext.current().attribute("length", value.length())
                        .attribute("valid", true)
                        .attribute("source", new StringBuilder("queue")))
                .build()
                .evaluate("42");

        EventData parse = span("events").getEvents().getFirst();
        assertThat(parse.getAttributes().get(stringKey("pipeline.step"))).isEqualTo("parse");
        assertThat(parse.getAttributes().get(longKey("length"))).isEqualTo(2L);
        assertThat(parse.getAttributes().get(booleanKey("valid"))).isTrue();
        assertThat(parse.getAttributes().get(stringKey("source"))).isEqualTo("queue");
    }

    @Test
    @DisplayName("Records the durations of the runs and of the steps by name and outcome")
    void recordsDurations() {
        ManualTicker ticker = new ManualTicker();
        Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("measured")
                .options(options(observer()).toBuilder().ticker(ticker).build())
                .check("positive", value -> {
                    ticker.advanceMillis(1500);
                    return value > 0;
                }, "must be positive")
                .build();

        pipeline.evaluate(1);
        pipeline.evaluate(-1);

        MetricData steps = metric("pipeline.step.duration");
        assertThat(steps.getUnit()).isEqualTo("s");
        assertThat(points(steps, "measured"))
                .extracting(point -> point.getAttributes().get(stringKey("pipeline.outcome")),
                        point -> point.getAttributes().get(stringKey("pipeline.step")),
                        HistogramPointData::getCount, HistogramPointData::getSum)
                .containsExactlyInAnyOrder(
                        tuple("succeeded", "positive", 1L, 1.5), tuple("rejected", "positive", 1L, 1.5));
        assertThat(points(metric("pipeline.run.duration"), "measured"))
                .extracting(point -> point.getAttributes().get(stringKey("pipeline.outcome")),
                        HistogramPointData::getSum)
                .containsExactlyInAnyOrder(tuple("succeeded", 1.5), tuple("rejected", 1.5));
    }

    @ParameterizedTest(name = "Spans of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Links the durations to the span of the run or of the step they measure, wherever it ends")
    void linksDurations(boolean stepSpans) {
        PipelineOptions options = options(OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                .stepSpans(stepSpans)
                .build());
        Scope server = tracer().spanBuilder("server").startSpan().makeCurrent();
        try {
            Pipeline.<String>builder("blocking")
                    .options(options)
                    .step("blocking step", value -> {
                    })
                    .build()
                    .run("value");
            CompletableFuture<Void> late = new CompletableFuture<>();
            CompletableFuture<String> future = FuturePipeline.<String>builder("future")
                    .options(options)
                    .step("future step", value -> late)
                    .build()
                    .run("value");
            late.complete(null);
            future.join();
            ReactorPipeline.<String>builder("reactor")
                    .options(options)
                    .step("reactor step", value -> Mono.empty())
                    .build()
                    .run("value")
                    .block();
            MutinyPipeline.<String>builder("mutiny")
                    .options(options)
                    .step("mutiny step", value -> Uni.createFrom().voidItem())
                    .build()
                    .run("value")
                    .await().indefinitely();
        } finally {
            server.close();
        }

        // Collected once, which takes the exemplars out of the histograms
        List<MetricData> metrics = OTEL.getMetrics();
        for (String pipeline : List.of("blocking", "future", "reactor", "mutiny")) {
            String step = stepSpans ? pipeline + " step" : pipeline;
            assertThat(linked(metrics, "pipeline.run.duration", pipeline)).containsExactly(span(pipeline).getSpanId());
            assertThat(linked(metrics, "pipeline.step.duration", pipeline)).containsExactly(span(step).getSpanId());
        }
    }

    @Test
    @DisplayName("Records no duration when the metrics are left out")
    void leavesMetricsOut() {
        OpenTelemetryObserver tracesOnly = OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                .metrics(false)
                .build();

        Pipeline.<Integer>builder("traced")
                .options(options(tracesOnly))
                .step("only", value -> {
                })
                .build()
                .run(1);

        assertThat(OTEL.getMetrics())
                .filteredOn(metric -> metric.getName().startsWith("pipeline."))
                .allSatisfy(metric -> assertThat(points(metric, "traced")).isEmpty());
        assertThat(OTEL.getSpans()).hasSize(2);
    }

    MetricData metric(String name) {
        return OTEL.getMetrics().stream()
                .filter(metric -> metric.getName().equals(name))
                .findFirst()
                .orElseThrow(() -> new AssertionError("No metric " + name));
    }

    /**
     * Gives the spans the durations of a pipeline link to through their exemplars.
     */
    List<String> linked(List<MetricData> metrics, String name, String pipeline) {
        return metrics.stream()
                .filter(metric -> metric.getName().equals(name))
                .flatMap(metric -> points(metric, pipeline).stream())
                .flatMap(point -> point.getExemplars().stream())
                .map(exemplar -> exemplar.getSpanContext().getSpanId())
                .toList();
    }

    List<HistogramPointData> points(MetricData metric, String pipeline) {
        return metric.getHistogramData().getPoints().stream()
                .filter(point -> pipeline.equals(point.getAttributes().get(stringKey("pipeline.name"))))
                .toList();
    }

    @Test
    @DisplayName("Leaves the span of a step emitting at once out of the code after it")
    void leavesSpanAfterSignal() {
        AtomicReference<SpanContext> after = new AtomicReference<>();
        ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                .options(options(observer()))
                .body((input, run) -> Mono.just(input).transform(run.step("call"))
                        .doOnNext(value -> after.set(Span.current().getSpanContext())));

        StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

        assertThat(span("call").getParentSpanId()).isEqualTo(span("reactive").getSpanId());
        assertThat(after.get().isValid()).isFalse();
    }

    @Test
    @DisplayName("Leaves no span to the code after a step whose call answers at once within its own, nor to its thread")
    void leavesSpanOfCall() throws Exception {
        List<SpanContext> after = new CopyOnWriteArrayList<>();
        ReactorPipeline<String, String> reactor = ReactorPipeline.<String>builder("reactor")
                .options(options(observer()))
                .map("trim", String::trim)
                .flatMap("lookup", value -> Mono.<String>create(sink -> call(() -> sink.success(value))))
                .build();
        MutinyPipeline<String, String> mutiny = MutinyPipeline.<String>builder("mutiny")
                .options(options(observer()))
                .map("strip", String::strip)
                .flatMap("find", value -> Uni.createFrom()
                        .<String>emitter(emitter -> call(() -> emitter.complete(value))))
                .build();

        SpanContext leftByReactor = spanLeftBy(() -> reactor.run("value")
                .doOnNext(value -> after.add(Span.current().getSpanContext()))
                .block());
        SpanContext leftByMutiny = spanLeftBy(() -> mutiny.run("value")
                .invoke(() -> after.add(Span.current().getSpanContext()))
                .await().indefinitely());

        assertThat(leftByReactor).isEqualTo(SpanContext.getInvalid());
        assertThat(leftByMutiny).isEqualTo(SpanContext.getInvalid());
        assertThat(after).containsExactly(SpanContext.getInvalid(), SpanContext.getInvalid());
        assertThat(OTEL.getSpans()).filteredOn(span -> span.getName().equals("call"))
                .extracting(SpanData::getParentSpanId, span -> span.getAttributes().get(booleanKey("current")))
                .containsExactlyInAnyOrder(
                        tuple(span("lookup").getSpanId(), true), tuple(span("find").getSpanId(), true));
    }

    @Test
    @DisplayName("Starts the span of a reactive nested run within the span of its step")
    void nestsReactorRun() {
        ReactorPipeline<String, String> validation = ReactorPipeline.<String>builder("validation")
                .options(options(observer()))
                .flatMap("format", Mono::just)
                .build();
        ReactorPipeline<String, String> intake = ReactorPipeline.<String>builder("intake")
                .options(options(observer()))
                .pipeline("validate", validation)
                .build();

        StepVerifier.create(intake.run("value")).expectNext("value").verifyComplete();

        assertThat(span("validation").getParentSpanId()).isEqualTo(span("validate").getSpanId());
        assertThat(span("format").getParentSpanId()).isEqualTo(span("validation").getSpanId());
    }

    @Test
    @DisplayName("Makes the span of a reactive run current in its conditions, nested in a step or not")
    void makesRunCurrentInConditions() {
        List<String> current = new CopyOnWriteArrayList<>();
        StepPredicate<String> condition = value -> current.add(Span.current().getSpanContext().getSpanId());
        ReactorPipeline<String, String> validation = ReactorPipeline.<String>builder("validation")
                .options(options(observer()))
                .step("format", value -> Mono.empty()).when(condition)
                .build();
        ReactorPipeline<String, String> intake = ReactorPipeline.<String>builder("intake")
                .options(options(observer()))
                .pipeline("validate", validation)
                .step("persist", value -> Mono.empty()).when(condition)
                .build();

        StepVerifier.create(intake.run("value")).expectNext("value").verifyComplete();

        assertThat(current).containsExactly(span("validation").getSpanId(), span("intake").getSpanId());
    }

    @ParameterizedTest(name = "Spans of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Writes the span of a step, or of its run without one, into the context of the subscription for the "
            + "Reactor instrumentation")
    void writesReactorContext(boolean stepSpans) {
        ContextPropagationOperator operator = ContextPropagationOperator.create();
        operator.registerOnEachOperator();
        try {
            Span outer = tracer().spanBuilder("outer").startSpan();
            AtomicReference<SpanContext> parentOfNested = new AtomicReference<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .options(options(OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                            .stepSpans(stepSpans)
                            .build()))
                    .flatMap("call", value -> Mono.just(value).map(found -> {
                        Span nested = tracer().spanBuilder("nested").startSpan();
                        parentOfNested.set(Span.current().getSpanContext());
                        nested.end();
                        return found;
                    }))
                    .build();

            StepVerifier.create(pipeline.run("value")
                            .contextWrite(context -> ContextPropagationOperator.storeOpenTelemetryContext(
                                    context, Context.root().with(outer))))
                    .expectNext("value")
                    .verifyComplete();
            outer.end();

            SpanData parent = span(stepSpans ? "call" : "reactive");
            assertThat(parentOfNested.get()).isEqualTo(parent.getSpanContext());
            assertThat(span("nested").getParentSpanId()).isEqualTo(parent.getSpanId());
        } finally {
            operator.resetOnEachOperator();
        }
    }

    @ParameterizedTest(name = "Spans of steps: {0}")
    @ValueSource(booleans = {true, false})
    @DisplayName("Runs what a step of a body calls as soon as it is requested within its span, or the one of its run, "
            + "under the Reactor instrumentation")
    void requestsWithinReactorContext(boolean stepSpans) {
        ContextPropagationOperator operator = ContextPropagationOperator.create();
        operator.registerOnEachOperator();
        Scope server = tracer().spanBuilder("server").startSpan().makeCurrent();
        try {
            AtomicReference<SpanContext> current = new AtomicReference<>();
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .options(options(OpenTelemetryObserver.builder(OTEL.getOpenTelemetry())
                            .stepSpans(stepSpans)
                            .build()))
                    .body((value, run) -> Mono.fromCallable(() -> {
                        current.set(Span.current().getSpanContext());
                        return value;
                    }).transform(run.step("call")));

            StepVerifier.create(pipeline.run("value")).expectNext("value").verifyComplete();

            assertThat(current.get()).isEqualTo(span(stepSpans ? "call" : "reactive").getSpanContext());
        } finally {
            server.close();
            operator.resetOnEachOperator();
        }
    }

    @Test
    @DisplayName("Gives the entries the Reactor instrumentation stores for a context")
    void givesStoredEntries() {
        Context context = Context.root().with(tracer().spanBuilder("step").startSpan());
        Map<Object, Object> stored = new HashMap<>();
        ContextPropagationOperator.storeOpenTelemetryContext(reactor.util.context.Context.empty(), context)
                .forEach(stored::put);

        assertThat(ReactorInstrumentation.entries(context)).isEqualTo(stored).containsValue(context);
    }

    @Test
    @DisplayName("Gives the context of the Java agent rather than the one of the step, once the agent stores its own")
    void givesAgentEntries() throws ReflectiveOperationException {
        Method store = AgentOperator.class
                .getMethod("storeOpenTelemetryContext", reactor.util.context.Context.class, Context.class);

        assertThat(ReactorInstrumentation.entries(store, Context.root()))
                .isEqualTo(Map.of("agent", new AgentContext(Context.root())));
    }

    /**
     * Stores a context as the operator of the instrumentation does once the Java agent changed it: under a key of the
     * agent, and as the context of the agent.
     */
    public static final class AgentOperator {

        private AgentOperator() {
        }

        /**
         * Stores a context, as the instrumentation declares it.
         *
         * @param stored  The context of Reactor
         * @param context The context of the application
         * @return The context of Reactor with the one of the agent
         */
        public static reactor.util.context.Context storeOpenTelemetryContext(reactor.util.context.Context stored,
                                                                             Context context) {
            return stored.put("agent", new AgentContext(context));
        }

    }

    /**
     * The context the agent keeps for one of the application, of a type of its own.
     */
    private record AgentContext(Context context) {
    }

}
