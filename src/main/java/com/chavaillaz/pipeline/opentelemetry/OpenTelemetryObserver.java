package com.chavaillaz.pipeline.opentelemetry;

import static io.opentelemetry.api.common.AttributeKey.stringKey;
import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.common.AttributesBuilder;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanBuilder;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.OrderedScope;
import com.chavaillaz.pipeline.internal.Results;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.RunStart;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;

/**
 * Gives each run a span, child of the span current when it starts, and each step a span, child of the one of its
 * run, both named after what they run, and records their durations in histograms:
 * <ul>
 *     <li>{@code pipeline.run.duration}, in seconds, by {@code pipeline.name} and {@code pipeline.outcome}</li>
 *     <li>{@code pipeline.step.duration}, in seconds, by {@code pipeline.name}, {@code pipeline.step} and
 *     {@code pipeline.outcome}</li>
 * </ul>
 * A failure records its exception and sets the status of the span to error. A rejection, an expected outcome, adds
 * the event {@code pipeline.rejected} with its reason, and leaves the status unset, so that the error rate of the
 * traces does not count it. The attributes the steps record are added to their spans, or to their events.
 * <p>
 * In an asynchronous pipeline, the span of a step, or the one of its run when the steps have none, is current while
 * the function of the step is called and its publisher subscribed, not in the operators after it. A Reactor pipeline
 * also writes it into the context of the subscription, for the Reactor instrumentation of OpenTelemetry when the
 * application has it.
 */
// The module requires OpenTelemetry statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires OpenTelemetry itself
@SuppressWarnings("exports")
public final class OpenTelemetryObserver implements PipelineObserver {

    /**
     * The name of the instrumentation scope of the spans and histograms.
     */
    public static final String INSTRUMENTATION = "com.chavaillaz.pipeline";

    static final AttributeKey<String> PIPELINE_NAME = stringKey("pipeline.name");
    static final AttributeKey<String> PIPELINE_KEY = stringKey("pipeline.key");
    static final AttributeKey<String> PIPELINE_STEP = stringKey("pipeline.step");
    static final AttributeKey<String> PIPELINE_OUTCOME = stringKey("pipeline.outcome");
    static final AttributeKey<String> PIPELINE_REASON = stringKey("pipeline.reason");
    static final String REJECTED_EVENT = "pipeline.rejected";

    /**
     * Boundaries suited to durations in seconds, the default ones of the SDK being meant for milliseconds.
     */
    private static final List<Double> BOUNDARIES =
            List.of(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0);

    private final Tracer tracer;
    private final @Nullable DoubleHistogram runDuration;
    private final @Nullable DoubleHistogram stepDuration;
    private final boolean stepSpans;

    private OpenTelemetryObserver(Builder builder) {
        this.tracer = builder.openTelemetry.getTracer(INSTRUMENTATION);
        this.stepSpans = builder.stepSpans;
        if (builder.metrics) {
            Meter meter = builder.openTelemetry.getMeter(INSTRUMENTATION);
            this.runDuration = meter.histogramBuilder("pipeline.run.duration")
                    .setUnit("s")
                    .setDescription("Duration of the runs of a pipeline")
                    .setExplicitBucketBoundariesAdvice(BOUNDARIES)
                    .build();
            this.stepDuration = meter.histogramBuilder("pipeline.step.duration")
                    .setUnit("s")
                    .setDescription("Duration of the steps of a pipeline")
                    .setExplicitBucketBoundariesAdvice(BOUNDARIES)
                    .build();
        } else {
            this.runDuration = null;
            this.stepDuration = null;
        }
    }

    /**
     * Creates the observer, with a span per step and the histograms.
     *
     * @param openTelemetry The OpenTelemetry of the application
     * @return The observer
     */
    public static OpenTelemetryObserver of(OpenTelemetry openTelemetry) {
        return builder(openTelemetry).build();
    }

    /**
     * Starts building the observer.
     *
     * @param openTelemetry The OpenTelemetry of the application
     * @return The builder
     */
    public static Builder builder(OpenTelemetry openTelemetry) {
        return new Builder(openTelemetry);
    }

    @Override
    public RunObservation start(RunStart run) {
        Context parent = Context.current();
        SpanBuilder builder = tracer.spanBuilder(run.pipeline())
                .setParent(parent)
                .setSpanKind(SpanKind.INTERNAL)
                .setAttribute(PIPELINE_NAME, run.pipeline());
        String key = run.key();
        if (key != null) {
            builder.setAttribute(PIPELINE_KEY, key);
        }
        Span span = builder.startSpan();
        return new RunSpan(run.pipeline(), span, parent.with(span));
    }

    private static String lowercase(Enum<?> outcome) {
        return outcome.name().toLowerCase(Locale.ROOT);
    }

    private static double seconds(Duration duration) {
        return duration.toNanos() / 1e9;
    }

    private static ObservationScope current(Context context) {
        Context before = Context.current();
        Scope scope = context.makeCurrent();
        return new ContextScope(scope, Context.current(), before);
    }

    /**
     * Gives the values a run or a step recorded as attributes, a number or a boolean keeping its type.
     */
    private static Attributes attributes(Map<String, @Nullable Object> values) {
        AttributesBuilder attributes = Attributes.builder();
        values.forEach((key, value) -> put(attributes, key, value));
        return attributes.build();
    }

    private static void put(AttributesBuilder attributes, String key, @Nullable Object value) {
        switch (value) {
            case null -> {
                // Nothing to add, an attribute having no null value
            }
            case Boolean bool -> attributes.put(key, bool);
            case Long number -> attributes.put(key, number);
            case Integer number -> attributes.put(key, number.longValue());
            case Short number -> attributes.put(key, number.longValue());
            case Byte number -> attributes.put(key, number.longValue());
            case Double number -> attributes.put(key, number);
            case Float number -> attributes.put(key, number.doubleValue());
            default -> attributes.put(key, Guard.text(value));
        }
    }

    /**
     * A context made current, which OpenTelemetry leaves on the thread when it is closed while another one is current.
     *
     * @param scope   The scope of the context
     * @param context The context, as OpenTelemetry gives it once current
     * @param before  The context current before
     */
    private record ContextScope(Scope scope, Context context, Context before) implements OrderedScope {

        @Override
        public void close() {
            scope.close();
        }

        @Override
        public boolean isInnermost() {
            // Never so under the Java agent, which gives another instance each time: the scope stays open then
            return context == Context.current();
        }

        @Override
        public ObservationScope outside() {
            return before.makeCurrent()::close;
        }

    }

    /**
     * The span of a run, and the thread running the code of the run within it, if any.
     */
    private final class RunSpan implements RunObservation {

        private final String pipeline;
        private final Span span;
        private final Context context;
        private final AtomicReference<@Nullable Thread> thread = new AtomicReference<>();

        private RunSpan(String pipeline, Span span, Context context) {
            this.pipeline = pipeline;
            this.span = span;
            this.context = context;
        }

        @Override
        public StepObservation startStep(StepStart step) {
            // On the thread of the run, its body may have put more in the context around the step, such as baggage
            Context around = thread.get() == Thread.currentThread() ? Context.current() : context;
            if (!stepSpans) {
                return new StepEvent(this, step.name(), around);
            }
            Span stepSpan = tracer.spanBuilder(step.name())
                    .setParent(context)
                    .setSpanKind(SpanKind.INTERNAL)
                    .setAttribute(PIPELINE_NAME, pipeline)
                    .setAttribute(PIPELINE_STEP, step.name())
                    .startSpan();
            return new StepSpan(this, step.name(), stepSpan, around.with(stepSpan));
        }

        @Override
        public ObservationScope makeCurrent() {
            ObservationScope scope = current(context);
            if (!thread.compareAndSet(null, Thread.currentThread())) {
                // A condition is tested in a scope of its own, which leaves the thread within the one of the run
                return scope;
            }
            return () -> {
                thread.set(null);
                scope.close();
            };
        }

        @Override
        public void end(RunReport report) {
            String key = report.key();
            if (key != null) {
                span.setAttribute(PIPELINE_KEY, key);
            }
            String outcome = lowercase(report.outcome());
            span.setAttribute(PIPELINE_OUTCOME, outcome);
            span.setAllAttributes(attributes(report.attributes()));
            String reason = report.reason();
            if (reason != null) {
                span.setAttribute(PIPELINE_REASON, reason);
            }
            Throwable error = report.error();
            if (report.outcome() == Outcome.FAILED) {
                // The span of a step failing with the same exception has it already, not one of a step it wraps
                if (error != null && (!stepSpans || report.steps().stream().noneMatch(step -> step.error() == error))) {
                    span.recordException(Results.readable(error));
                }
                span.setStatus(StatusCode.ERROR, reason != null ? reason : "");
            }
            span.end();
            if (runDuration != null) {
                runDuration.record(seconds(report.duration()),
                        Attributes.of(PIPELINE_NAME, pipeline, PIPELINE_OUTCOME, outcome), context);
            }
        }

        /**
         * Records the duration of a step in its context, whose span the exemplars link to: the thread ending the step
         * may have another one, or none.
         */
        private void recordStep(String name, StepResult result, Context stepContext) {
            if (stepDuration != null) {
                stepDuration.record(seconds(result.duration()), Attributes.of(PIPELINE_NAME, pipeline,
                        PIPELINE_STEP, name, PIPELINE_OUTCOME, lowercase(result.outcome())), stepContext);
            }
        }

    }

    /**
     * The span of a step.
     */
    private static final class StepSpan implements StepObservation {

        private final RunSpan run;
        private final String name;
        private final Span span;
        private final Context context;

        private StepSpan(RunSpan run, String name, Span span, Context context) {
            this.run = run;
            this.name = name;
            this.span = span;
            this.context = context;
        }

        @Override
        public ObservationScope makeCurrent() {
            return current(context);
        }

        @Override
        public Map<Object, Object> contextEntries() {
            return ReactorInstrumentation.entries(context);
        }

        @Override
        public void end(StepResult result) {
            span.setAttribute(PIPELINE_OUTCOME, lowercase(result.outcome()));
            span.setAllAttributes(attributes(result.attributes()));
            String reason = result.reason();
            Throwable error = result.error();
            if (result.outcome() == StepOutcome.FAILED) {
                if (error != null) {
                    span.recordException(Results.readable(error));
                }
                span.setStatus(StatusCode.ERROR, reason != null ? reason : "");
            } else if (result.outcome() == StepOutcome.REJECTED) {
                span.addEvent(REJECTED_EVENT, reason != null ? Attributes.of(PIPELINE_REASON, reason) : Attributes.empty());
            }
            span.end();
            run.recordStep(name, result, context);
        }

    }

    /**
     * A step recorded as an event of the span of its run, rather than as a span of its own.
     */
    private static final class StepEvent implements StepObservation {

        private final RunSpan run;
        private final String name;
        private final Context context;

        private StepEvent(RunSpan run, String name, Context context) {
            this.run = run;
            this.name = name;
            this.context = context;
        }

        @Override
        public ObservationScope makeCurrent() {
            return current(context);
        }

        @Override
        public Map<Object, Object> contextEntries() {
            return ReactorInstrumentation.entries(context);
        }

        @Override
        public void end(StepResult result) {
            AttributesBuilder attributes = Attributes.builder()
                    .put(PIPELINE_STEP, name)
                    .put(PIPELINE_OUTCOME, lowercase(result.outcome()));
            String reason = result.reason();
            if (reason != null) {
                attributes.put(PIPELINE_REASON, reason);
            }
            // The values the step recorded, which a span of its own would carry
            run.span.addEvent(name, attributes.putAll(attributes(result.attributes())).build());
            run.recordStep(name, result, run.context);
        }

    }

    /**
     * Builds the observer.
     */
    public static final class Builder {

        private final OpenTelemetry openTelemetry;
        private boolean stepSpans = true;
        private boolean metrics = true;

        private Builder(OpenTelemetry openTelemetry) {
            this.openTelemetry = requireNonNull(openTelemetry, "openTelemetry");
        }

        /**
         * Sets whether each step has a span of its own, which it does by default, or is an event of the span of its
         * run, when the volume of the traces matters as much as the one of the logs.
         *
         * @param stepSpans {@code false} for events
         * @return This builder
         */
        public Builder stepSpans(boolean stepSpans) {
            this.stepSpans = stepSpans;
            return this;
        }

        /**
         * Sets whether the durations are recorded in histograms, which they are by default.
         *
         * @param metrics {@code false} to leave them out
         * @return This builder
         */
        public Builder metrics(boolean metrics) {
            this.metrics = metrics;
            return this;
        }

        /**
         * Builds the observer.
         *
         * @return The observer
         */
        public OpenTelemetryObserver build() {
            return new OpenTelemetryObserver(this);
        }

    }

}
