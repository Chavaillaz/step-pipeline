package com.chavaillaz.pipeline;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

/**
 * How a step of a run ended.
 *
 * @param name       The name of the step
 * @param outcome    How it ended, or why it did not run
 * @param start      How long after the start of its run it started, zero when it did not run
 * @param duration   How long it ran, zero when it did not
 * @param reason     Why it was rejected or failed, if known
 * @param error      The exception it was rejected or failed with, if any
 * @param attributes The values it recorded, in the order it recorded them
 * @param notes      The remarks it made
 * @param nested     What the pipeline it ran did, for a step running another pipeline
 */
public record StepResult(
        String name,
        StepOutcome outcome,
        Duration start,
        Duration duration,
        @Nullable String reason,
        @Nullable Throwable error,
        Map<String, @Nullable Object> attributes,
        List<Note> notes,
        @Nullable RunReport nested) {

    /**
     * Creates the result of a step, keeping copies of its attributes and notes.
     */
    public StepResult {
        attributes = Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        notes = List.copyOf(notes);
    }

    /**
     * Creates the result of a step that did not run.
     *
     * @param name    The name of the step
     * @param outcome Why it did not run
     * @return The result, without start, duration, attributes or notes
     */
    public static StepResult of(String name, StepOutcome outcome) {
        return new StepResult(name, outcome, Duration.ZERO, Duration.ZERO, null, null, Map.of(), List.of(), null);
    }

    /**
     * Tells whether the step ran, whatever its outcome.
     *
     * @return {@code false} when it was skipped or not run
     */
    public boolean ran() {
        return outcome != StepOutcome.SKIPPED && outcome != StepOutcome.NOT_RUN;
    }

}
