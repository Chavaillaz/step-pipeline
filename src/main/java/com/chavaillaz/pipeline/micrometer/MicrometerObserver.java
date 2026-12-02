package com.chavaillaz.pipeline.micrometer;

import static java.util.Objects.requireNonNull;

import java.util.Locale;
import java.util.Map;

import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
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

    private static ObservationScope open(Observation observation) {
        Observation.Scope scope = observation.openScope();
        return scope::close;
    }

    private static void putAttributes(Observation observation, Map<String, @Nullable Object> attributes) {
        attributes.forEach((key, value) -> {
            if (value != null) {
                observation.highCardinalityKeyValue(key, text(value));
            }
        });
    }

    private static String text(Object value) {
        try {
            return String.valueOf(value);
        } catch (RuntimeException error) {
            return "<" + error.getClass().getSimpleName() + ">";
        }
    }

    /**
     * The observation of a run.
     */
    private final class RunObserved implements RunObservation {

        private final String pipeline;
        private final Observation observation;

        private RunObserved(String pipeline, Observation observation) {
            this.pipeline = pipeline;
            this.observation = observation;
        }

        @Override
        public StepObservation startStep(StepStart step) {
            if (!stepObservations) {
                return UNOBSERVED;
            }
            Observation stepObservation = Observation.createNotStarted(STEP_OBSERVATION, registry)
                    .contextualName(step.name())
                    .parentObservation(observation)
                    .lowCardinalityKeyValue("pipeline.name", pipeline)
                    .lowCardinalityKeyValue("pipeline.step", step.name())
                    .start();
            return new StepObserved(stepObservation);
        }

        @Override
        public ObservationScope makeCurrent() {
            return open(observation);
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
                observation.error(error);
            }
            observation.stop();
        }

    }

    /**
     * The observation of a step.
     */
    private static final class StepObserved implements StepObservation {

        private final Observation observation;

        private StepObserved(Observation observation) {
            this.observation = observation;
        }

        @Override
        public ObservationScope makeCurrent() {
            return open(observation);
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
                observation.error(error);
            } else if (result.outcome() == StepOutcome.REJECTED) {
                observation.event(Observation.Event.of("rejected"));
            }
            observation.stop();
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
         * Sets whether each step has an observation of its own, which it does by default.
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
