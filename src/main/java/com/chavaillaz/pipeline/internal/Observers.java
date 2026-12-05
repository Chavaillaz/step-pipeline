package com.chavaillaz.pipeline.internal;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.RunStart;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;

/**
 * The observers of a run taken together, each call guarded so that an observer failing affects neither the run nor
 * the other observers.
 */
final class Observers {

    private static final StepObservation NOOP_STEP = new StepObservation() {

        @Override
        public ObservationScope makeCurrent() {
            return ObservationScope.noop();
        }

        @Override
        public void end(StepResult result) {
            // Nobody observes the step
        }

    };

    private static final RunObservation NOOP_RUN = new RunObservation() {

        @Override
        public StepObservation startStep(StepStart step) {
            return NOOP_STEP;
        }

        @Override
        public ObservationScope makeCurrent() {
            return ObservationScope.noop();
        }

        @Override
        public void end(RunReport report) {
            // Nobody observes the run
        }

    };

    private Observers() {
    }

    /**
     * Gives the observation of a step that nobody observes.
     *
     * @return The observation, doing nothing
     */
    static StepObservation noopStep() {
        return NOOP_STEP;
    }

    /**
     * Starts the observations of a run.
     *
     * @param observers The observers of the run
     * @param run       The run starting
     * @return The observations taken together
     */
    static RunObservation start(List<PipelineObserver> observers, RunStart run) {
        if (observers.isEmpty()) {
            return NOOP_RUN;
        }
        List<RunObservation> started = new ArrayList<>(observers.size());
        for (PipelineObserver observer : observers) {
            RunObservation observation = Guard.get("start observing the run of " + run.pipeline(),
                    () -> observer.start(run), NOOP_RUN);
            if (observation != NOOP_RUN) {
                started.add(observation);
            }
        }
        return started.isEmpty() ? NOOP_RUN : new CompositeRun(started);
    }

    /**
     * Combines the scopes of several observations made current into one, closing them in the reverse order.
     */
    private static ObservationScope combine(List<ObservationScope> opened) {
        return () -> {
            for (int i = opened.size() - 1; i >= 0; i--) {
                ObservationScope scope = opened.get(i);
                Guard.run("close the scope of an observation", scope::close);
            }
        };
    }

    private record CompositeRun(List<RunObservation> observations) implements RunObservation {

        @Override
        public StepObservation startStep(StepStart step) {
            List<StepObservation> started = new ArrayList<>(observations.size());
            for (RunObservation observation : observations) {
                StepObservation stepObservation = Guard.get("start observing the step " + step.name(),
                        () -> observation.startStep(step), NOOP_STEP);
                if (stepObservation != NOOP_STEP) {
                    started.add(stepObservation);
                }
            }
            return started.isEmpty() ? NOOP_STEP : new CompositeStep(started);
        }

        @Override
        public ObservationScope makeCurrent() {
            List<ObservationScope> opened = new ArrayList<>(observations.size());
            for (RunObservation observation : observations) {
                opened.add(Guard.get("make the run current", observation::makeCurrent, ObservationScope.noop()));
            }
            return combine(opened);
        }

        @Override
        public void end(RunReport report) {
            for (RunObservation observation : observations) {
                Guard.run("end the observation of the run", () -> observation.end(report));
            }
        }

    }

    private record CompositeStep(List<StepObservation> observations) implements StepObservation {

        @Override
        public ObservationScope makeCurrent() {
            List<ObservationScope> opened = new ArrayList<>(observations.size());
            for (StepObservation observation : observations) {
                opened.add(Guard.get("make the step current", observation::makeCurrent, ObservationScope.noop()));
            }
            return combine(opened);
        }

        @Override
        public Map<Object, Object> contextEntries() {
            Map<Object, Object> entries = new LinkedHashMap<>();
            for (StepObservation observation : observations) {
                entries.putAll(Guard.get("give the context of the step", observation::contextEntries, Map.of()));
            }
            return entries;
        }

        @Override
        public void end(StepResult result) {
            for (StepObservation observation : observations) {
                Guard.run("end the observation of the step", () -> observation.end(result));
            }
        }

    }

}
