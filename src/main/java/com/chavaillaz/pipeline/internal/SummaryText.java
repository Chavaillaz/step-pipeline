package com.chavaillaz.pipeline.internal;

import static java.util.stream.Collectors.joining;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;

/**
 * Writes the summary of a run as text, the steps of a run nested in a step within brackets after it on one line, or
 * indented under it on lines of their own:
 * <pre>
 * order-intake [ORD-4712] rejected by validate in 4.1 ms: ✔ parse 2.0 ms, ✘ validate 0.1 ms (amount must be positive), · persist
 * order-intake [ORD-4713] rejected by checks/amount in 4.3 ms: ✔ parse 2.0 ms, ✘ checks 0.3 ms [✘ amount 0.1 ms (amount must be positive)], · persist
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
        String reason = ownReason(report);
        if (reason != null) {
            details = join("; ", shown(reason, options), details);
        }
        if (details != null) {
            text.append(" (").append(details).append(')');
        }
        List<Item> items = items(report.steps(), shownNotes(report), options);
        if (items.isEmpty()) {
            return text.toString();
        }
        return switch (options.format()) {
            case LINE -> text.append(": ").append(items.stream().map(Item::inline).collect(joining(", "))).toString();
            case LIST -> list(text, rows(items));
            case TABLE -> table(text, rows(items));
        };
    }

    /**
     * Describes a run and how it ended, without its duration: {@code order-intake [ORD-4712] rejected by validate}.
     *
     * @param report What the run did
     * @return The description
     */
    public static String headline(RunReport report) {
        StringBuilder text = new StringBuilder(oneLine(report.pipeline()));
        String key = report.key();
        if (key != null) {
            text.append(" [").append(oneLine(key)).append(']');
        }
        String steps = report.decidingPaths().stream().map(SummaryText::oneLine).collect(joining(", "));
        text.append(' ').append(switch (report.outcome()) {
            case SUCCEEDED -> "succeeded";
            case REJECTED -> steps.isEmpty() ? "rejected" : "rejected by " + steps;
            case FAILED -> steps.isEmpty() ? "failed" : "failed at " + steps;
            case CANCELLED -> steps.isEmpty() ? "cancelled" : "cancelled at " + steps;
        });
        return text.toString();
    }

    /**
     * Gives the reason of a run that no step shows: the whole reason of a run ended outside of its steps, or the one
     * of a rejection thrown outside of them after steps rejected the input.
     *
     * @param report What the run did
     * @return The reason, or {@code null} when the steps show it
     */
    private static @Nullable String ownReason(RunReport report) {
        List<StepResult> deciding = report.decidingSteps();
        if (deciding.isEmpty()) {
            return report.reason();
        }
        Throwable error = report.error();
        if (report.outcome() != Outcome.REJECTED || error == null
                || report.steps().stream().anyMatch(step -> step.error() == error)) {
            return null;
        }
        String reason = Results.reasonOf(error);
        return deciding.stream().anyMatch(step -> reason.equals(step.reason())) ? null : reason;
    }

    private static boolean shownNotes(RunReport report) {
        return report.outcome() != Outcome.SUCCEEDED;
    }

    private static List<Item> items(List<StepResult> steps, boolean notes, PipelineOptions options) {
        List<Item> items = new ArrayList<>(steps.size());
        int index = 0;
        while (index < steps.size()) {
            StepResult step = steps.get(index);
            int end = index + 1;
            if (options.collapseSteps() && collapsible(step.outcome()) && plain(step, notes, options)) {
                while (end < steps.size() && steps.get(end).outcome() == step.outcome()
                        && plain(steps.get(end), notes, options)) {
                    end++;
                }
            }
            String symbol = options.symbols().of(step.outcome());
            if (end - index > 1) {
                Duration total = steps.subList(index, end).stream()
                        .map(StepResult::duration)
                        .reduce(Duration.ZERO, Duration::plus);
                items.add(new Item(symbol, (end - index) + " steps", durationOf(step.outcome(), total), null,
                        List.of()));
            } else {
                RunReport nested = step.nested();
                List<Item> within = nested != null ? items(nested.steps(), notes, options) : List.of();
                items.add(new Item(symbol, oneLine(step.name()), durationOf(step.outcome(), step.duration()),
                        details(step, notes, options), within));
            }
            index = end;
        }
        return items;
    }

    /**
     * Tells whether a step shows nothing but how it ended, so that it can be counted with the steps next to it.
     */
    private static boolean plain(StepResult step, boolean notes, PipelineOptions options) {
        return step.nested() == null && details(step, notes, options) == null;
    }

    private static boolean collapsible(StepOutcome outcome) {
        return outcome == StepOutcome.SUCCEEDED || outcome == StepOutcome.SKIPPED || outcome == StepOutcome.NOT_RUN;
    }

    private static @Nullable String durationOf(StepOutcome outcome, Duration duration) {
        return outcome == StepOutcome.SKIPPED || outcome == StepOutcome.NOT_RUN ? null : Durations.format(duration);
    }

    private static @Nullable String details(StepResult step, boolean showNotes, PipelineOptions options) {
        RunReport nested = step.nested();
        if (nested == null) {
            return details(step.reason(), step.attributes(), step.notes(), showNotes, options);
        }
        // The steps of the nested run show their reasons, and the step the reason none of them shows. A step whose
        // nested run was cancelled, such as at the deadline of its group, ended for a reason of its own
        String reason = nested.decidingSteps().isEmpty() || nested.outcome() == Outcome.CANCELLED
                ? step.reason()
                : ownReason(nested);
        Map<String, @Nullable Object> attributes = new LinkedHashMap<>(step.attributes());
        attributes.putAll(nested.attributes());
        List<Note> notes = new ArrayList<>(step.notes());
        notes.addAll(nested.notes());
        return details(reason, attributes, notes, showNotes, options);
    }

    private static @Nullable String details(@Nullable String reason, Map<String, @Nullable Object> attributes,
                                            List<Note> notes, boolean showNotes, PipelineOptions options) {
        String values = attributes.isEmpty() ? null : attributes.entrySet().stream()
                .map(entry -> oneLine(entry.getKey()) + "=" + shown(text(entry.getValue()), options))
                .collect(joining(", "));
        String remarks = !showNotes || notes.isEmpty() ? null : notes.stream()
                .map(note -> shown(text(note), options))
                .collect(joining("; "));
        return join("; ", reason != null ? shown(reason, options) : null, values, remarks);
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
     * Writes a value as the summary shows it: cut short of the length the settings keep, then on one line.
     */
    private static String shown(String value, PipelineOptions options) {
        return oneLine(truncate(value, options));
    }

    /**
     * Writes a value or a name on one line, its line breaks and other control characters escaped, so that one spanning
     * lines, such as the message of some exceptions, neither breaks the layout of the summary nor forges a line.
     *
     * @param value The value or the name
     * @return The value, {@code \n} standing for a line feed
     */
    static String oneLine(String value) {
        StringBuilder escaped = null;
        for (int i = 0; i < value.length(); i++) {
            char character = value.charAt(i);
            if (control(character)) {
                if (escaped == null) {
                    escaped = new StringBuilder(value.length() + 16).append(value, 0, i);
                }
                escaped.append(switch (character) {
                    case '\n' -> "\\n";
                    case '\r' -> "\\r";
                    case '\t' -> "\\t";
                    default -> String.format(Locale.ROOT, "\\u%04x", (int) character);
                });
            } else if (escaped != null) {
                escaped.append(character);
            }
        }
        return escaped != null ? escaped.toString() : value;
    }

    private static boolean control(char character) {
        int type = Character.getType(character);
        return type == Character.CONTROL || type == Character.LINE_SEPARATOR || type == Character.PARAGRAPH_SEPARATOR;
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

    /**
     * Lists the items as lines, each followed by the items nested in it, indented.
     */
    private static List<Row> rows(List<Item> items) {
        List<Row> rows = new ArrayList<>();
        rows(items, "", rows);
        return rows;
    }

    private static void rows(List<Item> items, String indent, List<Row> rows) {
        for (Item item : items) {
            rows.add(new Row(indent, item));
            rows(item.nested(), indent + "  ", rows);
        }
    }

    private static String list(StringBuilder text, List<Row> rows) {
        for (Row row : rows) {
            text.append("\n  ").append(row.indent()).append(row.item().entry());
        }
        return text.toString();
    }

    private static String table(StringBuilder text, List<Row> rows) {
        int symbolWidth = width(rows, row -> row.item().symbol());
        int labelWidth = width(rows, row -> row.indent() + row.item().label());
        int durationWidth = width(rows, row -> row.item().duration());
        for (Row row : rows) {
            Item item = row.item();
            StringBuilder line = new StringBuilder("  ")
                    .append(row.indent())
                    .append(pad(item.symbol(), symbolWidth, false))
                    .append(' ')
                    .append(pad(item.label(), labelWidth - row.indent().length(), false));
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

    /**
     * Gives the width of a column: the length of its longest value.
     */
    private static int width(List<Row> rows, Function<Row, @Nullable String> column) {
        return rows.stream()
                .map(column)
                .mapToInt(value -> value == null ? 0 : value.length())
                .max()
                .orElse(0);
    }

    private static String pad(String value, int width, boolean left) {
        String spaces = " ".repeat(Math.max(0, width - value.length()));
        return left ? spaces + value : value + spaces;
    }

    /**
     * A step, or consecutive steps counted together, as shown, with the steps of the run it nested.
     */
    private record Item(String symbol, String label, @Nullable String duration, @Nullable String details,
                        List<Item> nested) {

        /**
         * Writes the item without the items nested in it: {@code ✘ amount 0.1 ms (amount must be positive)}.
         */
        String entry() {
            StringBuilder text = new StringBuilder(symbol).append(' ').append(label);
            if (duration != null) {
                text.append(' ').append(duration);
            }
            if (details != null) {
                text.append(" (").append(details).append(')');
            }
            return text.toString();
        }

        /**
         * Writes the item followed by the items nested in it, within brackets.
         */
        String inline() {
            if (nested.isEmpty()) {
                return entry();
            }
            return entry() + " [" + nested.stream().map(Item::inline).collect(joining(", ")) + "]";
        }

    }

    /**
     * An item as a line of a list or a table, indented as deep as it is nested.
     */
    private record Row(String indent, Item item) {
    }

}
