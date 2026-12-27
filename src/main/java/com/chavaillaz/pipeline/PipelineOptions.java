package com.chavaillaz.pipeline;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;
import java.util.function.Predicate;

import org.jspecify.annotations.Nullable;
import org.slf4j.event.Level;

import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.summary.SummaryFormat;
import com.chavaillaz.pipeline.summary.SummaryWriter;
import com.chavaillaz.pipeline.summary.Symbols;

/**
 * The settings pipelines share: how their summaries are written, who observes their runs, and which exceptions
 * reject an input rather than fail. Immutable, and shared by as many pipelines as need them.
 */
public final class PipelineOptions {

    private static final PipelineOptions DEFAULTS = builder().build();

    private final SummaryFormat format;
    private final Map<Outcome, Level> levels;
    private final Symbols symbols;
    private final boolean collapseSteps;
    private final String fieldPrefix;
    private final int maxValueLength;
    private final @Nullable Duration slowRun;
    private final Level slowRunLevel;
    private final @Nullable SummaryWriter summaryWriter;
    private final List<PipelineObserver> observers;
    private final List<Predicate<? super Throwable>> rejections;
    private final LongSupplier ticker;

    private PipelineOptions(Builder builder) {
        this.format = builder.format;
        this.levels = new EnumMap<>(builder.levels);
        this.symbols = builder.symbols;
        this.collapseSteps = builder.collapseSteps;
        this.fieldPrefix = builder.fieldPrefix;
        this.maxValueLength = builder.maxValueLength;
        this.slowRun = builder.slowRun;
        this.slowRunLevel = builder.slowRunLevel;
        this.summaryWriter = builder.summaryWriter;
        this.observers = List.copyOf(builder.observers);
        this.rejections = List.copyOf(builder.rejections);
        this.ticker = builder.ticker;
    }

    /**
     * Gives the default settings: a summary on one line, logged at {@code INFO} when the run succeeded, at
     * {@code WARN} when rejected or cancelled and at {@code ERROR} when failed, however long it took, with its fields
     * prefixed by {@code pipeline.}, and no observer.
     *
     * @return The default settings
     */
    public static PipelineOptions defaults() {
        return DEFAULTS;
    }

    /**
     * Starts settings from the defaults.
     *
     * @return The builder
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Starts settings from these ones.
     *
     * @return The builder, holding these settings
     */
    public Builder toBuilder() {
        return new Builder(this);
    }

    /**
     * Gives how the summary lays out the steps.
     *
     * @return The format of the summary
     */
    public SummaryFormat format() {
        return format;
    }

    /**
     * Gives the level the summary of a run is logged at.
     *
     * @param outcome How the run ended
     * @return The level of its summary
     */
    public Level level(Outcome outcome) {
        return levels.get(outcome);
    }

    /**
     * Gives the symbols marking how each step ended.
     *
     * @return The symbols
     */
    public Symbols symbols() {
        return symbols;
    }

    /**
     * Tells whether consecutive steps with nothing to show are counted rather than listed.
     *
     * @return {@code true} when they are counted
     */
    public boolean collapseSteps() {
        return collapseSteps;
    }

    /**
     * Gives the prefix of the fields written in MDC.
     *
     * @return The prefix, such as {@code pipeline.}
     */
    public String fieldPrefix() {
        return fieldPrefix;
    }

    /**
     * Gives the length beyond which a reason, an attribute or a note is cut short in the summary.
     *
     * @return The number of characters kept
     */
    public int maxValueLength() {
        return maxValueLength;
    }

    /**
     * Gives the duration beyond which a run is slow.
     *
     * @return The duration, or {@code null} when no run is slow
     */
    public @Nullable Duration slowRun() {
        return slowRun;
    }

    /**
     * Gives the level the summary of a slow run is logged at, at least.
     *
     * @return The level
     */
    public Level slowRunLevel() {
        return slowRunLevel;
    }

    /**
     * Tells whether a run is slow.
     *
     * @param duration How long the run took
     * @return {@code true} when it took longer than the duration given to {@link Builder#slowRun(Duration, Level)}
     */
    public boolean isSlow(Duration duration) {
        return slowRun != null && duration.compareTo(slowRun) > 0;
    }

    /**
     * Gives the writer replacing the summary logged through SLF4J.
     *
     * @return The writer, or {@code null} for the summary logged
     */
    public @Nullable SummaryWriter summaryWriter() {
        return summaryWriter;
    }

    /**
     * Gives the observers of the runs.
     *
     * @return The observers, in the order they were added
     */
    public List<PipelineObserver> observers() {
        return observers;
    }

    /**
     * Gives the source of time the durations are measured with.
     *
     * @return The source of time, in nanoseconds
     */
    public LongSupplier ticker() {
        return ticker;
    }

    /**
     * Tells whether an exception rejects the input rather than fails the run.
     *
     * @param error The exception a step threw
     * @return {@code true} for a {@link RejectedException}, an exception of a type given to
     * {@link Builder#rejectOn(Class)}, or one meeting a condition given to {@link Builder#rejectOn(Predicate)}
     */
    public boolean isRejection(Throwable error) {
        if (error instanceof RejectedException) {
            return true;
        }
        for (Predicate<? super Throwable> rejection : rejections) {
            // A condition failing on an exception leaves it the failure it is, rather than ending the run with its own
            if (Guard.get("tell whether an exception rejects the input", () -> rejection.test(error), false)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Builds settings, starting from the defaults.
     */
    public static final class Builder {

        private SummaryFormat format = SummaryFormat.LINE;
        private final Map<Outcome, Level> levels = new EnumMap<>(Map.of(
                Outcome.SUCCEEDED, Level.INFO,
                Outcome.REJECTED, Level.WARN,
                Outcome.FAILED, Level.ERROR,
                Outcome.CANCELLED, Level.WARN));
        private Symbols symbols = Symbols.UNICODE;
        private boolean collapseSteps;
        private String fieldPrefix = "pipeline.";
        private int maxValueLength = 256;
        private @Nullable Duration slowRun;
        private Level slowRunLevel = Level.WARN;
        private @Nullable SummaryWriter summaryWriter;
        private final List<PipelineObserver> observers = new ArrayList<>();
        private final List<Predicate<? super Throwable>> rejections = new ArrayList<>();
        private LongSupplier ticker = System::nanoTime;

        private Builder() {
        }

        private Builder(PipelineOptions options) {
            this.format = options.format;
            this.levels.putAll(options.levels);
            this.symbols = options.symbols;
            this.collapseSteps = options.collapseSteps;
            this.fieldPrefix = options.fieldPrefix;
            this.maxValueLength = options.maxValueLength;
            this.slowRun = options.slowRun;
            this.slowRunLevel = options.slowRunLevel;
            this.summaryWriter = options.summaryWriter;
            this.observers.addAll(options.observers);
            this.rejections.addAll(options.rejections);
            this.ticker = options.ticker;
        }

        /**
         * Sets how the summary lays out the steps, {@link SummaryFormat#LINE} by default.
         *
         * @param format The format of the summary
         * @return This builder
         */
        public Builder format(SummaryFormat format) {
            this.format = requireNonNull(format, "format");
            return this;
        }

        /**
         * Sets the level the summary of a run is logged at, such as {@code DEBUG} for the runs that succeeded,
         * to keep only the problems in production.
         *
         * @param outcome How the run ended
         * @param level   The level of its summary
         * @return This builder
         */
        public Builder level(Outcome outcome, Level level) {
            this.levels.put(requireNonNull(outcome, "outcome"), requireNonNull(level, "level"));
            return this;
        }

        /**
         * Sets the symbols marking how each step ended, {@link Symbols#UNICODE} by default.
         *
         * @param symbols The symbols
         * @return This builder
         */
        public Builder symbols(Symbols symbols) {
            this.symbols = requireNonNull(symbols, "symbols");
            return this;
        }

        /**
         * Sets whether consecutive steps with nothing to show, such as succeeded steps without attributes, are
         * counted ({@code ✔ 38 steps 12 ms}) rather than listed, which they are by default. The time shown is the one
         * during which they ran, those running at once not adding up.
         *
         * @param collapseSteps {@code true} to count them
         * @return This builder
         */
        public Builder collapseSteps(boolean collapseSteps) {
            this.collapseSteps = collapseSteps;
            return this;
        }

        /**
         * Sets the prefix of the fields written in MDC, {@code pipeline.} by default.
         *
         * @param fieldPrefix The prefix, which can be empty
         * @return This builder
         */
        public Builder fieldPrefix(String fieldPrefix) {
            this.fieldPrefix = requireNonNull(fieldPrefix, "fieldPrefix");
            return this;
        }

        /**
         * Sets the length beyond which a reason, an attribute or a note is cut short in the summary, 256 by default.
         *
         * @param maxValueLength The number of characters kept
         * @return This builder
         * @throws IllegalArgumentException If the length is not positive
         */
        public Builder maxValueLength(int maxValueLength) {
            if (maxValueLength < 1) {
                throw new IllegalArgumentException("The length kept must be positive: " + maxValueLength);
            }
            this.maxValueLength = maxValueLength;
            return this;
        }

        /**
         * Makes the runs taking longer than a duration slow: their summary says so, and is logged at least at the
         * level given, such as {@code WARN} for a run that succeeded, to be noticed without a dashboard.
         *
         * @param threshold The duration beyond which a run is slow
         * @param level     The level the summary of a slow run is logged at, at least
         * @return This builder
         * @throws IllegalArgumentException If the duration is not positive
         */
        public Builder slowRun(Duration threshold, Level level) {
            requireNonNull(threshold, "threshold");
            if (threshold.isNegative() || threshold.isZero()) {
                throw new IllegalArgumentException("The duration of a slow run must be positive: " + threshold);
            }
            this.slowRun = threshold;
            this.slowRunLevel = requireNonNull(level, "level");
            return this;
        }

        /**
         * Sets a writer replacing the summary logged through SLF4J.
         *
         * @param summaryWriter The writer
         * @return This builder
         */
        public Builder summaryWriter(SummaryWriter summaryWriter) {
            this.summaryWriter = requireNonNull(summaryWriter, "summaryWriter");
            return this;
        }

        /**
         * Adds an observer of the runs, after those added before.
         *
         * @param observer The observer
         * @return This builder
         */
        public Builder observer(PipelineObserver observer) {
            this.observers.add(requireNonNull(observer, "observer"));
            return this;
        }

        /**
         * Makes an exception of the application reject an input rather than fail the run, such as the one its
         * validation throws. A run throws it unchanged, unless checked.
         *
         * @param type The type of the exception, its subtypes included
         * @return This builder
         */
        public Builder rejectOn(Class<? extends Throwable> type) {
            requireNonNull(type, "type");
            this.rejections.add(type::isInstance);
            return this;
        }

        /**
         * Makes the exceptions meeting a condition reject an input rather than fail the run, such as the client
         * errors of a service, whose type its server errors share. A run throws them unchanged, unless checked. A
         * condition throwing is logged, and taken as not met.
         *
         * @param condition The condition on the exception a step failed with
         * @return This builder
         */
        public Builder rejectOn(Predicate<? super Throwable> condition) {
            this.rejections.add(requireNonNull(condition, "condition"));
            return this;
        }

        /**
         * Sets the source of time the durations are measured with, {@link System#nanoTime()} by default.
         *
         * @param ticker The source of time, in nanoseconds
         * @return This builder
         */
        public Builder ticker(LongSupplier ticker) {
            this.ticker = requireNonNull(ticker, "ticker");
            return this;
        }

        /**
         * Builds the settings.
         *
         * @return The settings
         */
        public PipelineOptions build() {
            return new PipelineOptions(this);
        }

    }

}
