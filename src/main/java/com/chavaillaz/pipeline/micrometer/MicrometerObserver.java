package com.chavaillaz.pipeline.micrometer;

import static java.util.Objects.requireNonNull;

import java.util.Locale;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import io.micrometer.observation.NullObservation;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.OpenTelemetryContext;
import com.chavaillaz.pipeline.internal.OrderedScope;
import com.chavaillaz.pipeline.internal.Results;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.RunStart;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;

/**
 * Gives each run an observation {@value #RUN_OBSERVATION}, child of the observation current when it starts, and each
 * step an observation {@value #STEP_OBSERVATION}, child of the one of its run, named after what they run. Their
 * handlers make them timers by {@code pipeline.name}, {@code pipeline.step} and {@code pipeline.outcome}, and spans
 * through the tracing bridge of the application.
 * <p>
 * A failure is given to its observation as its error. A rejection, an expected outcome, is an event
 * {@code rejected}, which the meter handler counts as {@code pipeline.step.rejected}. The key of a run and the
 * attributes the steps record are high cardinality values, kept out of the metrics.
 * <p>
 * In a Reactor pipeline, the observation of a step is written into the context of its subscription, where the
 * automatic context propagation of Reactor ({@code Hooks.enableAutomaticContextPropagation()}) makes it current for
 * the instrumented calls of the step.
 */
// The module requires Micrometer statically, not transitively, so that an application not using it needs it at
// no point: one using this type requires Micrometer itself
@SuppressWarnings("exports")
public final class MicrometerObserver implements PipelineObserver {

    /**
     * The name of the observation of a run.
     */
    public static final String RUN_OBSERVATION = "pipeline.run";

    /**
     * The name of the observation of a step.
     */
    public static final String STEP_OBSERVATION = "pipeline.step";

    /**
     * The key under which the context propagation of Micrometer reads the current observation from the context of
     * a subscription: the one of {@code ObservationThreadLocalAccessor}, whose library the application brings.
     */
    static final String CONTEXT_KEY = "micrometer.observation";

    private static final StepObservation UNOBSERVED = new StepObservation() {

        @Override
        public ObservationScope makeCurrent() {
            return ObservationScope.noop();
        }

        @Override
        public void end(StepResult result) {
            // The steps are not observed
        }

    };

    private final ObservationRegistry registry;
    private final boolean stepObservations;

    private MicrometerObserver(Builder builder) {
        this.registry = builder.registry;
        this.stepObservations = builder.stepObservations;
    }

    /**
     * Creates the observer, with an observation per step.
     *
     * @param registry The observation registry of the application
     * @return The observer
     */
    public static MicrometerObserver of(ObservationRegistry registry) {
        return builder(registry).build();
    }

    /**
     * Starts building the observer.
     *
     * @param registry The observation registry of the application
     * @return The builder
     */
    public static Builder builder(ObservationRegistry registry) {
        return new Builder(registry);
    }

    @Override
    public RunObservation start(RunStart run) {
        Observation observation = Observation.createNotStarted(RUN_OBSERVATION, registry)
                .contextualName(run.pipeline())
                .lowCardinalityKeyValue("pipeline.name", run.pipeline());
        String key = run.key();
        if (key != null) {
            observation.highCardinalityKeyValue("pipeline.key", key);
        }
        return new RunObserved(run.pipeline(), observation.start());
    }

    private static String lowercase(Enum<?> outcome) {
        return outcome.name().toLowerCase(Locale.ROOT);
    }

    private static void putAttributes(Observation observation, Map<String, @Nullable Object> attributes) {
        attributes.forEach((key, value) -> {
            if (value != null) {
                observation.highCardinalityKeyValue(key, Guard.text(value));
            }
        });
    }

    /**
     * Gives an exception to its observation, which ends all the same when a handler fails on it. The handlers are
     * given one they can read, such as the one of a tracing bridge, which writes it on a span.
     */
    private static void putError(Observation observation, Throwable error) {
        Guard.run("give an exception to its observation", () -> {
            Throwable readable = Results.readable(error);
            observation.error(readable);
            if (readable != error) {
                // The meter handler takes the type of the exception itself, once the observation ends
                observation.getContext().setError(error);
            }
        });
    }

    /**
     * An observation made current, and its span with it when the application has a tracing bridge. A call may put a
     * span of its own in the context of OpenTelemetry without the registry knowing, so that both are looked at.
     */
    private final class ObservedScope implements OrderedScope {

        private final @Nullable Observation before = registry.getCurrentObservation();
        private final @Nullable Object contextBefore = OpenTelemetryContext.current();
        private final Observation.Scope scope;
        private final Observation.@Nullable Scope current;
        private final @Nullable Object context;

        private ObservedScope(Observation observation) {
            scope = observation.openScope();
            current = registry.getCurrentObservationScope();
            context = OpenTelemetryContext.current();
        }

        @Override
        public void close() {
            scope.close();
        }

        @Override
        public boolean isInnermost() {
            return registry.getCurrentObservationScope() == current && OpenTelemetryContext.current() == context;
        }

        @Override
        public ObservationScope outside() {
            ObservationScope outside = new ObservedScope(
                    before != null ? before : new NullObservation(registry).start());
            // The span current before may be one of no observation, such as the one of a server. When its context
            // cannot be made current again, the scope just opened still has to be closed
            return new Scopes(outside, Guard.get("make the span around the step current",
                    () -> OpenTelemetryContext.makeCurrent(contextBefore), ObservationScope.noop()));
        }

    }

    /**
     * Two scopes closed as one.
     *
     * @param outer The scope opened first, closed last
     * @param inner The scope opened within it
     */
    private record Scopes(ObservationScope outer, ObservationScope inner) implements ObservationScope {

        @Override
        public void close() {
            inner.close();
            outer.close();
        }

    }

    /**
     * The observation of a run, and the thread running the code of the run within it, if any.
     */
    private final class RunObserved implements RunObservation {

        private final String pipeline;
        private final Observation observation;
        private final AtomicReference<@Nullable Thread> thread = new AtomicReference<>();

        private RunObserved(String pipeline, Observation observation) {
            this.pipeline = pipeline;
            this.observation = observation;
        }

        @Override
        public StepObservation startStep(StepStart step) {
            if (!stepObservations) {
                return unobserved();
            }
            Observation stepObservation = Observation.createNotStarted(STEP_OBSERVATION, registry)
                    .contextualName(step.name())
                    .parentObservation(observation)
                    .lowCardinalityKeyValue("pipeline.name", pipeline)
                    .lowCardinalityKeyValue("pipeline.step", step.name())
                    .start();
            return stepObservation.isNoop() ? unobserved() : new StepObserved(stepObservation);
        }

        /**
         * Gives a step without an observation of its own, left out by the observer or by the registry.
         */
        private StepObservation unobserved() {
            // A run the registry does not observe leaves its steps the observation around it, such as of a server
            return observation.isNoop() ? UNOBSERVED : new StepUnobserved(this);
        }

        @Override
        public ObservationScope makeCurrent() {
            if (observation.isNoop()) {
                // As for its steps, a run the registry does not observe leaves current the observation around it
                return ObservationScope.noop();
            }
            ObservationScope scope = new ObservedScope(observation);
            // A condition is tested in a scope of its own, which leaves the thread within the one of the run, if any
            return thread.compareAndSet(null, Thread.currentThread())
                    ? new Scopes(scope, () -> thread.set(null)) : scope;
        }

        @Override
        public void end(RunReport report) {
            String key = report.key();
            if (key != null) {
                observation.highCardinalityKeyValue("pipeline.key", key);
            }
            observation.lowCardinalityKeyValue("pipeline.outcome", lowercase(report.outcome()));
            putAttributes(observation, report.attributes());
            String reason = report.reason();
            if (reason != null) {
                observation.highCardinalityKeyValue("pipeline.reason", reason);
            }
            Throwable error = report.error();
            if (report.outcome() == Outcome.FAILED && error != null) {
                putError(observation, error);
            }
            observation.stop();
        }

    }

    /**
     * The observation of a step.
     */
    private final class StepObserved implements StepObservation {

        private final Observation observation;

        private StepObserved(Observation observation) {
            this.observation = observation;
        }

        @Override
        public ObservationScope makeCurrent() {
            return new ObservedScope(observation);
        }

        @Override
        public Map<Object, Object> contextEntries() {
            return Map.of(CONTEXT_KEY, observation);
        }

        @Override
        public void end(StepResult result) {
            observation.lowCardinalityKeyValue("pipeline.outcome", lowercase(result.outcome()));
            putAttributes(observation, result.attributes());
            String reason = result.reason();
            if (reason != null) {
                observation.highCardinalityKeyValue("pipeline.reason", reason);
            }
            Throwable error = result.error();
            if (result.outcome() == StepOutcome.FAILED && error != null) {
                putError(observation, error);
            } else if (result.outcome() == StepOutcome.REJECTED) {
                observation.event(Observation.Event.of("rejected"));
            }
            observation.stop();
        }

    }

    /**
     * A step without an observation of its own, which runs within the one of its run.
     */
    private final class StepUnobserved implements StepObservation {

        private final RunObserved run;

        private StepUnobserved(RunObserved run) {
            this.run = run;
        }

        @Override
        public ObservationScope makeCurrent() {
            // The thread of the run is within its observation already, or within one its body opened around the step.
            // On another thread, one of the body cannot be told from the one of a call whose end starts the step: the
            // run replaces either
            return run.thread.get() == Thread.currentThread() ? ObservationScope.noop() : new ObservedScope(run.observation);
        }

        @Override
        public Map<Object, Object> contextEntries() {
            return Map.of(CONTEXT_KEY, run.observation);
        }

        @Override
        public void end(StepResult result) {
            // The run only is observed
        }

    }

    /**
     * Builds the observer.
     */
    public static final class Builder {

        private final ObservationRegistry registry;
        private boolean stepObservations = true;

        private Builder(ObservationRegistry registry) {
            this.registry = requireNonNull(registry, "registry");
        }

        /**
         * Sets whether each step has an observation of its own, which it does by default, or runs within the one of
         * its run.
         *
         * @param stepObservations {@code false} to only observe the runs
         * @return This builder
         */
        public Builder stepObservations(boolean stepObservations) {
            this.stepObservations = stepObservations;
            return this;
        }

        /**
         * Builds the observer.
         *
         * @return The observer
         */
        public MicrometerObserver build() {
            return new MicrometerObserver(this);
        }

    }

}
