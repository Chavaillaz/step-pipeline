package com.chavaillaz.pipeline.internal;

import static java.nio.charset.StandardCharsets.US_ASCII;
import static java.util.stream.Collectors.joining;

import java.nio.charset.CharsetEncoder;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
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
import com.chavaillaz.pipeline.summary.Symbols;

/**
 * Writes the summary of a run as text, the steps of a run nested in a step within brackets after it on one line, or
 * under it on lines of their own:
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
        List<Item> items = items(report.steps(), Duration.ZERO, shownNotes(report), options);
        if (items.isEmpty()) {
            return text.toString();
        }
        return switch (options.format()) {
            case LINE -> text.append(": ").append(items.stream().map(Item::inline).collect(joining(", "))).toString();
            case LIST -> list(text, rows(items, Indent.SPACES));
            case TABLE -> table(text, rows(items, Indent.SPACES), null);
            case TREE -> table(text, rows(items, tree(options.symbols())), null);
            case TIMELINE -> table(text, rows(items, tree(options.symbols())),
                    new Timeline(report.duration(), ascii(options.symbols())));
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
     * of an exception rejecting the run that was thrown outside of them, after steps rejected the input.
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
        if (report.outcome() != Outcome.REJECTED || error == null || repeatsStep(error, report.steps())) {
            return null;
        }
        String reason = Results.reasonOf(error);
        return deciding.stream().anyMatch(step -> reason.equals(step.reason())) ? null : reason;
    }

    /**
     * Tells whether an exception is the one of a step, or wraps a rejection without a message of its own, such as an
     * {@code ExecutionException}.
     */
    private static boolean repeatsStep(Throwable error, List<StepResult> steps) {
        Throwable wrapper = null;
        for (Throwable cause : Results.chainOf(error)) {
            if (wrapper != null && !Results.reasonOf(wrapper).equals(Guard.text(cause))) {
                return false;
            }
            if (cause instanceof StopSignal || steps.stream().anyMatch(step -> step.error() == cause)) {
                return true;
            }
            wrapper = cause;
        }
        return false;
    }

    private static boolean shownNotes(RunReport report) {
        return report.outcome() != Outcome.SUCCEEDED;
    }

    /**
     * Lists the steps as shown, their run starting at the base given on the time axis of the summary.
     */
    private static List<Item> items(List<StepResult> steps, Duration base, boolean notes,
                                    PipelineOptions options) {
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
                List<StepResult> counted = steps.subList(index, end);
                items.add(new Item(symbol, (end - index) + " steps", durationOf(step.outcome(), covered(counted)),
                        null, interval(base, counted), List.of()));
            } else {
                RunReport nested = step.nested();
                List<Item> within = nested != null
                        ? items(nested.steps(), nestedStart(base, step, nested), notes, options)
                        : List.of();
                items.add(new Item(symbol, oneLine(step.name()), durationOf(step.outcome(), step.duration()),
                        details(step, notes, options), interval(base, List.of(step)), within));
            }
            index = end;
        }
        return items;
    }

    /**
     * Gives the time during which steps ran, counted once when several of them ran at once.
     */
    private static Duration covered(List<StepResult> steps) {
        List<StepResult> started = steps.stream().sorted(Comparator.comparing(StepResult::start)).toList();
        Duration covered = Duration.ZERO;
        Duration end = started.getFirst().start();
        for (StepResult step : started) {
            Duration from = step.start().compareTo(end) > 0 ? step.start() : end;
            Duration to = step.start().plus(step.duration());
            if (to.compareTo(from) > 0) {
                covered = covered.plus(to.minus(from));
                end = to;
            }
        }
        return covered;
    }

    /**
     * Gives when steps ran on the time axis of the summary, from the first start to the last end.
     *
     * @return The interval, {@code null} for steps that did not run
     */
    private static @Nullable Interval interval(Duration base, List<StepResult> steps) {
        if (!steps.get(0).ran()) {
            return null;
        }
        Duration start = steps.stream().map(StepResult::start).min(Comparator.naturalOrder()).orElseThrow();
        Duration end = steps.stream()
                .map(step -> step.start().plus(step.duration()))
                .max(Comparator.naturalOrder())
                .orElseThrow();
        return new Interval(base.plus(start), base.plus(end));
    }

    /**
     * Places a nested run on the time axis of the summary, ending with its step rather than starting with it: the
     * step of a group waits for a thread before running it.
     */
    private static Duration nestedStart(Duration base, StepResult step, RunReport nested) {
        Duration start = base.plus(step.start());
        Duration ending = start.plus(step.duration()).minus(nested.duration());
        return ending.compareTo(start) > 0 ? ending : start;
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
                .map(entry -> oneLine(entry.getKey()) + "=" + shown(Guard.text(entry.getValue()), options))
                .collect(joining(", "));
        String remarks = !showNotes || notes.isEmpty() ? null : notes.stream()
                .map(note -> shown(Guard.text(note), options))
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
    private static List<Row> rows(List<Item> items, Indent indent) {
        List<Row> rows = new ArrayList<>();
        rows(items, "", indent, rows);
        return rows;
    }

    private static void rows(List<Item> items, String prefix, Indent indent, List<Row> rows) {
        for (int index = 0; index < items.size(); index++) {
            Item item = items.get(index);
            boolean last = index == items.size() - 1;
            rows.add(new Row(prefix + (last ? indent.lastItem() : indent.item()), item));
            rows(item.nested(), prefix + (last ? indent.belowLast() : indent.below()), indent, rows);
        }
    }

    /**
     * Gives the lines of a tree, drawn in ASCII when every symbol is.
     */
    private static Indent tree(Symbols symbols) {
        return ascii(symbols) ? Indent.ASCII_TREE : Indent.TREE;
    }

    /**
     * Tells whether every symbol is ASCII, so that the lines and bars are too, for a log pipeline mangling Unicode.
     */
    private static boolean ascii(Symbols symbols) {
        CharsetEncoder ascii = US_ASCII.newEncoder();
        return Arrays.stream(StepOutcome.values()).map(symbols::of).allMatch(ascii::canEncode);
    }

    private static String list(StringBuilder text, List<Row> rows) {
        for (Row row : rows) {
            text.append('\n').append(row.prefix()).append(row.item().entry());
        }
        return text.toString();
    }

    /**
     * Lays out the lines in columns, with the bar of each item when given a timeline.
     */
    private static String table(StringBuilder text, List<Row> rows, @Nullable Timeline timeline) {
        int symbolWidth = width(rows, row -> row.item().symbol());
        int labelWidth = width(rows, row -> row.prefix() + row.item().label());
        int durationWidth = width(rows, row -> row.item().duration());
        // No bar shown when no step ran
        Timeline bars = rows.stream().anyMatch(row -> row.item().interval() != null) ? timeline : null;
        for (Row row : rows) {
            Item item = row.item();
            StringBuilder line = new StringBuilder(row.prefix())
                    .append(pad(item.symbol(), symbolWidth, false))
                    .append(' ')
                    .append(pad(item.label(), labelWidth - row.prefix().length(), false));
            if (durationWidth > 0) {
                line.append("  ").append(pad(item.duration() == null ? "" : item.duration(), durationWidth, true));
            }
            if (bars != null) {
                Interval interval = item.interval();
                line.append("  ").append(pad(interval == null ? "" : bars.bar(interval), Timeline.WIDTH, false));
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
                        @Nullable Interval interval, List<Item> nested) {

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
     * An item as a line, after the spaces or the lines of a tree showing how deep it is nested.
     */
    private record Row(String prefix, Item item) {
    }

    /**
     * What a line starts with, as deep as its item is nested: spaces, or the lines of a tree.
     *
     * @param item      Before an item followed by others
     * @param lastItem  Before the last item
     * @param below     Before the items nested in an item followed by others
     * @param belowLast Before the items nested in the last item
     */
    private record Indent(String item, String lastItem, String below, String belowLast) {

        static final Indent SPACES = new Indent("  ", "  ", "  ", "  ");
        static final Indent TREE = new Indent("├─ ", "└─ ", "│  ", "   ");
        static final Indent ASCII_TREE = new Indent("|-- ", "`-- ", "|   ", "    ");

    }

    /**
     * When an item ran, from the start of the run the summary is about.
     *
     * @param start When it started
     * @param end   When it ended
     */
    private record Interval(Duration start, Duration end) {
    }

    /**
     * Draws when items ran on the time axis of a run, which spans {@link #WIDTH} characters.
     *
     * @param total The duration of the run
     * @param ascii Whether the bars are drawn in ASCII
     */
    private record Timeline(Duration total, boolean ascii) {

        static final int WIDTH = 20;
        private static final String[] EIGHTHS = {"", "▏", "▎", "▍", "▌", "▋", "▊", "▉"};

        /**
         * Draws the bar of an interval: from the character nearest to its start, to the eighth of a character
         * nearest to its end, at least a mark. In ASCII, a {@code #} for each character, or a {@code |} below half
         * of one.
         */
        String bar(Interval interval) {
            int first = Math.clamp(Math.round(position(interval.start()) / 8), 0, WIDTH - 1);
            int eighths = Math.clamp(Math.round(position(interval.end())), first * 8 + 1, WIDTH * 8) - first * 8;
            String before = " ".repeat(first);
            if (ascii) {
                int characters = Math.round(eighths / 8f);
                return before + (characters == 0 ? "|" : "#".repeat(characters));
            }
            return before + "█".repeat(eighths / 8) + EIGHTHS[eighths % 8];
        }

        /**
         * Gives where a time falls on the timeline, in eighths of a character from its start.
         */
        private double position(Duration time) {
            return total.isZero()
                    ? 0
                    : Durations.saturatedNanos(time) * (WIDTH * 8.0) / Durations.saturatedNanos(total);
        }

    }

}
