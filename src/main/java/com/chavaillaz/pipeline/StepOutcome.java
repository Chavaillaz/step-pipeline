package com.chavaillaz.pipeline;

/**
 * How a step of a run ended, or why it did not run.
 */
public enum StepOutcome {

    /**
     * The step completed.
     */
    SUCCEEDED,

    /**
     * The step refused the input: its check did not hold, or it threw a rejection.
     */
    REJECTED,

    /**
     * The step threw an unexpected exception.
     */
    FAILED,

    /**
     * The condition of the step did not hold, so it did not run.
     */
    SKIPPED,

    /**
     * An earlier step stopped the run before this one.
     */
    NOT_RUN,

    /**
     * The subscriber of a reactive run cancelled it while the step was running.
     */
    CANCELLED

}
