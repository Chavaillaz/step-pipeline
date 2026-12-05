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
     * The step did not run: its condition did not hold, or the body chose not to run it.
     */
    SKIPPED,

    /**
     * An earlier step stopped the run before this one.
     */
    NOT_RUN,

    /**
     * The step was cancelled while running, such as by the subscriber of a reactive run or the caller of a future
     * one, or still ran when its run ended.
     */
    CANCELLED

}
