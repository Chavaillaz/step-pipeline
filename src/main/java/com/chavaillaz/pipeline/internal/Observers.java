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

    private static final String CLOSE = "close the scope of an observation";
    private static final String LEAVE = "leave the scope of an observation";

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
                Guard.run(CLOSE, scope::close);
            }
        };
    }

    /**
     * Leaves a step for a while, for what runs outside of it.
     *
     * @param scope The scope its observation made the step current with
     * @return The scope to close on this same thread to go back to the step
     */
    static ObservationScope outside(ObservationScope scope) {
        return scope instanceof StepScopes scopes ? scopes.outside() : ObservationScope.noop();
    }

    /**
     * The scopes the observations of a step made it current with, in the order of their opening.
     */
    private record StepScopes(List<StepObservation> observations, List<ObservationScope> opened)
            implements ObservationScope {

        @Override
        public void close() {
            combine(opened).close();
        }

        /**
         * Closes the scopes, the last one opened first, to open them again on the way back. When the code of the step
         * still has a scope open within one of them, this one and those opened before it are left open instead, what
         * was current before made current again on top. The scope of an observer of the application, which has no way
         * to do so, is closed all the same.
         */
        private ObservationScope outside() {
            List<ObservationScope> outside = new ArrayList<>(opened.size());
            boolean innermost = true;
            for (int i = opened.size() - 1; i >= 0; i--) {
                int index = i;
                ObservationScope scope = opened.get(i);
                if (scope instanceof OrderedScope ordered
                        && !(innermost && Guard.get(LEAVE, ordered::isInnermost, false))) {
                    innermost = false;
                    outside.add(Guard.get(LEAVE, ordered::outside, ObservationScope.noop()));
                } else {
                    Guard.run(CLOSE, scope::close);
                    outside.add(() -> opened.set(index, open(observations.get(index))));
                }
            }
            return combine(outside);
        }

        private static ObservationScope open(StepObservation observation) {
            return Guard.get("make the step current", observation::makeCurrent, ObservationScope.noop());
        }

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
                opened.add(StepScopes.open(observation));
            }
            return new StepScopes(observations, opened);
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
