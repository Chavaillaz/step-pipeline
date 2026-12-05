package com.chavaillaz.pipeline.summary;

import static java.util.Objects.requireNonNull;

import com.chavaillaz.pipeline.StepOutcome;

/**
 * The symbols marking how each step ended in the summary of a run.
 *
 * @param succeeded The symbol of a step that succeeded
 * @param rejected  The symbol of a step that rejected the input
 * @param failed    The symbol of a step that failed
 * @param skipped   The symbol of a step whose condition did not hold
 * @param notRun    The symbol of a step the run never reached
 * @param cancelled The symbol of a step cancelled while running
 */
public record Symbols(String succeeded, String rejected, String failed, String skipped, String notRun,
                      String cancelled) {

    /**
     * The default symbols: ✔ succeeded, ✘ rejected, ⚠ failed, ○ skipped, · not run, ⊘ cancelled.
     */
    public static final Symbols UNICODE = new Symbols("✔", "✘", "⚠", "○", "·", "⊘");

    /**
     * Symbols for a log pipeline that mangles Unicode: + succeeded, x rejected, ! failed, - skipped, . not run,
     * / cancelled.
     */
    public static final Symbols ASCII = new Symbols("+", "x", "!", "-", ".", "/");

    /**
     * Creates the symbols, refusing a missing one, which would fail each summary showing it.
     */
    public Symbols {
        requireNonNull(succeeded, "succeeded");
        requireNonNull(rejected, "rejected");
        requireNonNull(failed, "failed");
        requireNonNull(skipped, "skipped");
        requireNonNull(notRun, "notRun");
        requireNonNull(cancelled, "cancelled");
    }

    /**
     * Gives the symbol of an outcome.
     *
     * @param outcome How the step ended
     * @return Its symbol
     */
    public String of(StepOutcome outcome) {
        return switch (outcome) {
            case SUCCEEDED -> succeeded;
            case REJECTED -> rejected;
            case FAILED -> failed;
            case SKIPPED -> skipped;
            case NOT_RUN -> notRun;
            case CANCELLED -> cancelled;
        };
    }

}
