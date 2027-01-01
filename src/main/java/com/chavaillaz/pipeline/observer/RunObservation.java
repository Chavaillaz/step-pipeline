package com.chavaillaz.pipeline.observer;

import com.chavaillaz.pipeline.RunReport;

/**
 * The observation of a run.
 */
@FunctionalInterface
public interface RunObservation {

    /**
     * Starts observing a step of the run, on the thread starting it.
     *
     * @param step The step starting
     * @return The observation of the step, doing nothing by default
     */
    default StepObservation startStep(StepStart step) {
        return result -> {
        };
    }

    /**
     * Makes the run current on this thread, such as its span. The steps of a synchronous run execute within it, each
     * condition of an asynchronous one is tested within it, on the thread reaching the step, and the summary of every
     * run is written within it.
     *
     * @return The scope to close on this same thread, doing nothing by default
     */
    default ObservationScope makeCurrent() {
        return ObservationScope.noop();
    }

    /**
     * Ends the observation, once the summary of the run is written.
     *
     * @param report What the run did
     */
    void end(RunReport report);

}
