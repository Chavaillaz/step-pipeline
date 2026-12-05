package com.chavaillaz.pipeline;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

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
     * Gives the paths of the steps that decided how the run ended, as the summary names them: for a step running a
     * nested run, its name followed by the paths deciding that run, such as {@code validate/amount}.
     *
     * @return The paths, none when the run succeeded or ended outside of its steps
     */
    public List<String> decidingPaths() {
        Set<String> paths = new LinkedHashSet<>();
        for (StepResult step : decidingSteps()) {
            RunReport nested = step.nested();
            List<String> within = nested != null ? nested.decidingPaths() : List.of();
            if (within.isEmpty()) {
                paths.add(step.name());
            } else {
                within.forEach(path -> paths.add(step.name() + "/" + path));
            }
        }
        return List.copyOf(paths);
    }

    /**
     * Finds a step by its path, as the summary names it: its name, or for a step of a nested run, the path of the
     * step running that run followed by its name, such as {@code validate/amount}.
     *
     * @param path The path of the step
     * @return The first step at that path, if any
     */
    public Optional<StepResult> step(String path) {
        requireNonNull(path, "path");
        for (StepResult step : steps) {
            if (step.name().equals(path)) {
                return Optional.of(step);
            }
        }
        for (StepResult step : steps) {
            RunReport nested = step.nested();
            String prefix = step.name() + "/";
            if (nested != null && path.startsWith(prefix)) {
                Optional<StepResult> found = nested.step(path.substring(prefix.length()));
                if (found.isPresent()) {
                    return found;
                }
            }
        }
        return Optional.empty();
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
