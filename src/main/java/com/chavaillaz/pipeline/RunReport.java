package com.chavaillaz.pipeline;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.internal.SummaryText;

/**
 * What a run of a pipeline did, which its summary is written from.
 *
 * @param pipeline   The name of the pipeline
 * @param key        What identifies the run, such as the identifier of the message it processed, if known
 * @param outcome    How the run ended
 * @param duration   How long it ran
 * @param steps      Its steps, in the order it reached them, then those it never reached
 * @param attributes The values recorded outside of its steps
 * @param notes      The remarks made outside of its steps
 * @param reason     Why it was rejected or failed, if it was
 * @param error      The exception it failed or was rejected with, if any
 */
public record RunReport(
        String pipeline,
        @Nullable String key,
        Outcome outcome,
        Duration duration,
        List<StepResult> steps,
        Map<String, @Nullable Object> attributes,
        List<Note> notes,
        @Nullable String reason,
        @Nullable Throwable error) {

    /**
     * Creates the report of a run, keeping copies of its steps, attributes and notes.
     */
    public RunReport {
        steps = List.copyOf(steps);
        attributes = Collections.unmodifiableMap(new LinkedHashMap<>(attributes));
        notes = List.copyOf(notes);
    }

    /**
     * Gives the steps that rejected the input.
     *
     * @return The rejected steps, in the order they ran
     */
    public List<StepResult> rejections() {
        return steps.stream()
                .filter(step -> step.outcome() == StepOutcome.REJECTED)
                .toList();
    }

    /**
     * Gives the steps that decided how the run ended: those rejecting it, the one it failed at, or the one running
     * when it was cancelled.
     *
     * @return The deciding steps, none when it succeeded or ended outside of its steps
     */
    public List<StepResult> decidingSteps() {
        StepOutcome deciding = switch (outcome) {
            case SUCCEEDED -> null;
            case REJECTED -> StepOutcome.REJECTED;
            case FAILED -> StepOutcome.FAILED;
            case CANCELLED -> StepOutcome.CANCELLED;
        };
        if (deciding == null) {
            return List.of();
        }
        List<StepResult> found = steps.stream()
                .filter(step -> step.outcome() == deciding)
                .toList();
        // A failure the code handled leaves its step failed in a run failing later, for another reason: only the
        // step whose exception the run ended with, as it was thrown or as the cause of another one, decided it
        if (outcome == Outcome.FAILED) {
            return found.stream()
                    .filter(step -> step.error() != null && causes(error, step.error()))
                    .toList();
        }
        return found;
    }

    /**
     * Writes the summary of the run as the options lay it out, such as for a writer sending it elsewhere.
     *
     * @param options The settings of the summary: its format, its symbols and the length of the values kept
     * @return The text of the summary, as logged with these settings
     */
    public String summary(PipelineOptions options) {
        return SummaryText.render(this, requireNonNull(options, "options"));
    }

    private static boolean causes(@Nullable Throwable error, Throwable cause) {
        // Bounded, as a chain of causes can loop back on itself
        Throwable current = error;
        for (int depth = 0; current != null && depth < 64; depth++, current = current.getCause()) {
            if (current == cause) {
                return true;
            }
        }
        return false;
    }

}
