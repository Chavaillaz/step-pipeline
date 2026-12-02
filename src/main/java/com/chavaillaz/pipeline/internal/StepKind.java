package com.chavaillaz.pipeline.internal;

/**
 * What a step does with the value of the run.
 */
public enum StepKind {

    /**
     * Produces the value the next steps are given.
     */
    TRANSFORM,

    /**
     * Acts on the value, which passes on unchanged.
     */
    ACTION,

    /**
     * Verifies the value, which passes on unchanged, and keeps running after an earlier rejection when the
     * pipeline continues after one.
     */
    RULE

}
