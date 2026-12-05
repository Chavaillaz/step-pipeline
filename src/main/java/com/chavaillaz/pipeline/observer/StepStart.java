package com.chavaillaz.pipeline.observer;

/**
 * A step starting.
 *
 * @param pipeline The name of the pipeline
 * @param name     The name of the step
 * @param index    The position of the step among the steps of the run, as its report lists them, from zero
 */
public record StepStart(String pipeline, String name, int index) {
}
