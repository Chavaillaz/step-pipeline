package com.chavaillaz.pipeline.observer;

/**
 * Watches the runs of the pipelines it is given to, such as to trace or measure them.
 * <p>
 * An observer that throws fails no run: the exception is logged, and the run carries on without it.
 */
@FunctionalInterface
public interface PipelineObserver {

    /**
     * Starts observing a run, on the thread starting it.
     *
     * @param run The run starting
     * @return The observation of the run, which its steps and its end are given to
     */
    RunObservation start(RunStart run);

}
