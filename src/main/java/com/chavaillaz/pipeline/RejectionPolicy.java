package com.chavaillaz.pipeline;

/**
 * What a pipeline does once a step rejects its input.
 */
public enum RejectionPolicy {

    /**
     * The first rejection ends the run: the steps after it do not run.
     */
    STOP,

    /**
     * The rules following a rejection still run, so that the run reports every rule its input breaks. The run ends
     * at the first step after them that is not a rule: a step changing the value, or acting on it, never runs on an
     * input a rule refused.
     */
    CONTINUE

}
