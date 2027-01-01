package com.chavaillaz.pipeline.internal;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepPredicate;

/**
 * A step a builder declared, whatever the pipeline running it.
 *
 * @param <S> The type of the step
 */
public interface DeclaredStep<S extends DeclaredStep<S>> {

    /**
     * Gives the name of the step.
     *
     * @return The name
     */
    String name();

    /**
     * Gives what the step does with the value of the run.
     *
     * @return The kind of the step
     */
    StepKind kind();

    /**
     * Gives a copy of the step, only run when the condition holds as well as the one it had.
     *
     * @param condition The condition on the value the step is given
     * @return The step under that condition
     */
    S when(StepPredicate<@Nullable Object> condition);

}
