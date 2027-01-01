package com.chavaillaz.pipeline.observer;

import java.util.Map;

import com.chavaillaz.pipeline.StepResult;

/**
 * The observation of a step.
 */
@FunctionalInterface
public interface StepObservation {

    /**
     * Makes the step current on this thread, such as its span, each time code of the step runs: a synchronous step
     * runs within it, and an asynchronous one while its function is called and its publisher subscribed. When this
     * publisher emits meanwhile, the scope is closed for the operators after the step, and the step made current again
     * for the publisher.
     *
     * @return The scope to close on this same thread, doing nothing by default
     */
    default ObservationScope makeCurrent() {
        return ObservationScope.noop();
    }

    /**
     * Gives the entries a Reactor pipeline writes into the context its step subscribes with, for the
     * instrumentation reading the current observation there rather than on the thread.
     *
     * @return The entries, none by default
     */
    default Map<Object, Object> contextEntries() {
        return Map.of();
    }

    /**
     * Ends the observation, once the step ended.
     *
     * @param result How the step ended
     */
    void end(StepResult result);

}
