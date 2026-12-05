package com.chavaillaz.pipeline;

/**
 * How a run of a pipeline ended.
 */
public enum Outcome {

    /**
     * Every step that ran succeeded, or failed with an exception the code handled.
     */
    SUCCEEDED,

    /**
     * A step refused the input: a rule not met, an expected business failure.
     */
    REJECTED,

    /**
     * The run ended with an unexpected exception.
     */
    FAILED,

    /**
     * The subscriber of a reactive run, or the caller of a future one, cancelled it before it ended.
     */
    CANCELLED

}
