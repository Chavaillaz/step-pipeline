package com.chavaillaz.pipeline.internal;

import static java.util.stream.Collectors.joining;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.summary.SummaryFormat;

/**
 * Writes the summary of a run as text:
 * <pre>
 * order-intake [ORD-4712] rejected by validate in 4.1 ms: ✔ parse 2.0 ms, ✘ validate 0.1 ms (amount must be positive), · persist
 * </pre>
 */
public final class SummaryText {

    private static final String ELLIPSIS = "...";

    private SummaryText() {
    }

    /**
     * Writes the summary of a run.
     *
     * @param report  What the run did
     * @param options How the summary is laid out
     * @return The summary
     */
    public static String render(RunReport report, PipelineOptions options) {
        StringBuilder text = new StringBuilder(headline(report))
                .append(" in ")
                .append(Durations.format(report.duration()));
        Duration slowRun = options.slowRun();
        if (slowRun != null && options.isSlow(report.duration())) {
            text.append(", slower than ").append(Durations.format(slowRun));
        }
        String details = details(null, report.attributes(), report.notes(), shownNotes(report), options);
        String reason = report.reason();
        if (reason != null && report.decidingSteps().isEmpty()) {
            // Ended outside of its steps: the reason has no step to stand next to
            details = join("; ", truncate(reason, options), details);
        }
        if (details != null) {
            text.append(" (").append(details).append(')');
        }
        List<Item> items = items(report, options);
        if (items.isEmpty()) {
            return text.toString();
        }
        if (options.format() == SummaryFormat.TABLE) {
            return table(text, items);
        }
        return text.append(": ")
                .append(items.stream().map(Item::inline).collect(joining(", ")))
                .toString();
    }

    /**
     * Describes a run and how it ended, without its duration: {@code order-intake [ORD-4712] rejected by validate}.
     *
     * @param report What the run did
     * @return The description
     */
    public static String headline(RunReport report) {
        StringBuilder text = new StringBuilder(report.pipeline());
        String key = report.key();
        if (key != null) {
            text.append(" [").append(key).append(']');
        }
        String steps = report.decidingSteps().stream()
                .map(StepResult::name)
                .distinct()
                .collect(joining(", "));
        text.append(' ').append(switch (report.outcome()) {
            case SUCCEEDED -> "succeeded";
            case REJECTED -> steps.isEmpty() ? "rejected" : "rejected by " + steps;
            case FAILED -> steps.isEmpty() ? "failed" : "failed at " + steps;
            case CANCELLED -> steps.isEmpty() ? "cancelled" : "cancelled at " + steps;
        });
        return text.toString();
    }

    private static boolean shownNotes(RunReport report) {
        return report.outcome() != Outcome.SUCCEEDED;
    }

    private static List<Item> items(RunReport report, PipelineOptions options) {
        boolean notes = shownNotes(report);
        List<Item> items = new ArrayList<>(report.steps().size());
        List<StepResult> steps = report.steps();
        int index = 0;
        while (index < steps.size()) {
            StepResult step = steps.get(index);
            String details = details(step, notes, options);
            int end = index + 1;
            if (options.collapseSteps() && details == null && collapsible(step.outcome())) {
                while (end < steps.size() && steps.get(end).outcome() == step.outcome()
                        && details(steps.get(end), notes, options) == null) {
                    end++;
                }
            }
            String symbol = options.symbols().of(step.outcome());
            if (end - index > 1) {
                Duration total = steps.subList(index, end).stream()
                        .map(StepResult::duration)
                        .reduce(Duration.ZERO, Duration::plus);
                items.add(new Item(symbol, (end - index) + " steps", durationOf(step.outcome(), total), null));
            } else {
                items.add(new Item(symbol, step.name(), durationOf(step.outcome(), step.duration()), details));
            }
            index = end;
        }
        return items;
    }

    private static boolean collapsible(StepOutcome outcome) {
        return outcome == StepOutcome.SUCCEEDED || outcome == StepOutcome.SKIPPED || outcome == StepOutcome.NOT_RUN;
    }

    private static @Nullable String durationOf(StepOutcome outcome, Duration duration) {
        return outcome == StepOutcome.SKIPPED || outcome == StepOutcome.NOT_RUN ? null : Durations.format(duration);
    }

    private static @Nullable String details(StepResult step, boolean showNotes, PipelineOptions options) {
        return details(step.reason(), step.attributes(), step.notes(), showNotes, options);
    }

    private static @Nullable String details(@Nullable String reason, Map<String, @Nullable Object> attributes,
                                            List<Note> notes, boolean showNotes, PipelineOptions options) {
        String values = attributes.isEmpty() ? null : attributes.entrySet().stream()
                .map(entry -> entry.getKey() + "=" + truncate(text(entry.getValue()), options))
                .collect(joining(", "));
        String remarks = !showNotes || notes.isEmpty() ? null : notes.stream()
                .map(note -> truncate(text(note), options))
                .collect(joining("; "));
        return join("; ", reason != null ? truncate(reason, options) : null, values, remarks);
    }

    private static @Nullable String join(String separator, @Nullable String... parts) {
        StringBuilder joined = new StringBuilder();
        for (String part : parts) {
            if (part != null && !part.isEmpty()) {
                if (!joined.isEmpty()) {
                    joined.append(separator);
                }
                joined.append(part);
            }
        }
        return joined.isEmpty() ? null : joined.toString();
    }

    /**
     * Writes a value shown in the summary, a value that cannot be written costing its own place only.
     *
     * @param value The value of an attribute, or a note
     * @return The value as text
     */
    static String text(@Nullable Object value) {
        try {
            return value instanceof Note note ? note.message() : String.valueOf(value);
        } catch (Throwable error) {
            Guard.rethrowFatal(error);
            return "<" + Results.describe(error) + ">";
        }
    }

    /**
     * Cuts a value short of the length the settings keep, without splitting a character in two.
     *
     * @param value   The value
     * @param options The settings giving the length kept
     * @return The value, followed by an ellipsis once cut
     */
    static String truncate(String value, PipelineOptions options) {
        int max = options.maxValueLength();
        if (value.length() <= max) {
            return value;
        }
        int end = Character.isHighSurrogate(value.charAt(max - 1)) ? max - 1 : max;
        return value.substring(0, end) + ELLIPSIS;
    }

    private static String table(StringBuilder text, List<Item> items) {
        int labelWidth = items.stream().mapToInt(item -> item.label().length()).max().orElse(0);
        int durationWidth = items.stream()
                .mapToInt(item -> item.duration() == null ? 0 : item.duration().length())
                .max()
                .orElse(0);
        for (Item item : items) {
            StringBuilder line = new StringBuilder("  ")
                    .append(item.symbol())
                    .append(' ')
                    .append(pad(item.label(), labelWidth, false));
            if (durationWidth > 0) {
                line.append("  ").append(pad(item.duration() == null ? "" : item.duration(), durationWidth, true));
            }
            if (item.details() != null) {
                line.append("  ").append(item.details());
            }
            text.append('\n').append(line.toString().stripTrailing());
        }
        return text.toString();
    }

    private static String pad(String value, int width, boolean left) {
        String spaces = " ".repeat(Math.max(0, width - value.length()));
        return left ? spaces + value : value + spaces;
    }

    /**
     * A step, or consecutive steps counted together, as shown.
     */
    private record Item(String symbol, String label, @Nullable String duration, @Nullable String details) {

        String inline() {
            StringBuilder text = new StringBuilder(symbol).append(' ').append(label);
            if (duration != null) {
                text.append(' ').append(duration);
            }
            if (details != null) {
                text.append(" (").append(details).append(')');
            }
            return text.toString();
        }

    }

}
