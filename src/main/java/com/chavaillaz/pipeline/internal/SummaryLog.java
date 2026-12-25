package com.chavaillaz.pipeline.internal;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.event.Level;
import org.slf4j.spi.LoggingEventBuilder;

import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Logs the summary of a run through SLF4J, its fields put in MDC for that event only.
 */
final class SummaryLog {

    /**
     * The names of the fields describing a run, which no attribute takes, even when the run has no value for one.
     */
    private static final List<String> RUN_FIELDS = List.of("name", "key", "outcome", "duration", "slow", "step",
            "reason");

    private SummaryLog() {
    }

    /**
     * Logs the summary of a run, unless its level is off, in which case nothing is formatted.
     *
     * @param report  What the run did
     * @param logger  The logger of the pipeline
     * @param options How the summary is written
     */
    static void write(RunReport report, Logger logger, PipelineOptions options) {
        Level level = level(report, options);
        if (!logger.isEnabledForLevel(level)) {
            return;
        }
        String message = SummaryText.render(report, options);
        ObservationScope fields = Mdc.put(fields(report, options));
        try {
            LoggingEventBuilder event = logger.atLevel(level);
            Throwable error = report.error();
            if (report.outcome() == Outcome.FAILED && error != null) {
                // The stack trace goes in the same event, a rejection carrying none
                event = event.setCause(Results.readable(error));
            }
            // An argument rather than the pattern, whose {} the backend would take for a placeholder
            event.log("{}", message);
        } finally {
            fields.close();
        }
    }

    /**
     * Gives the level of a summary: the one of the outcome of its run, raised to the one of slow runs when the run
     * is slow.
     *
     * @param report  What the run did
     * @param options The levels of the summaries
     * @return The level
     */
    static Level level(RunReport report, PipelineOptions options) {
        Level level = options.level(report.outcome());
        Level slow = options.slowRunLevel();
        return options.isSlow(report.duration()) && slow.toInt() > level.toInt() ? slow : level;
    }

    /**
     * Gives the fields of the summary event: the attributes of the run and of its steps, those of the runs nested in
     * them included, then the fields describing the run, whose names no attribute takes.
     *
     * @param report  What the run did
     * @param options The prefix of the fields, and the length kept of their values
     * @return The fields, by name
     */
    static Map<String, String> fields(RunReport report, PipelineOptions options) {
        String prefix = options.fieldPrefix();
        Map<String, String> fields = new LinkedHashMap<>();
        report.attributes().forEach((key, value) -> put(fields, prefix + key, value, options));
        putAttributes(fields, report.steps(), options);
        // A run without a key, a reason or a deciding step, or not slow, has no such field: no attribute stands for it
        RUN_FIELDS.forEach(name -> fields.remove(prefix + name));
        fields.put(prefix + "name", report.pipeline());
        String key = report.key();
        if (key != null) {
            fields.put(prefix + "key", key);
        }
        fields.put(prefix + "outcome", report.outcome().name());
        fields.put(prefix + "duration", String.valueOf(report.duration().toMillis()));
        if (options.isSlow(report.duration())) {
            fields.put(prefix + "slow", "true");
        }
        String steps = String.join(",", report.decidingPaths());
        if (!steps.isEmpty()) {
            fields.put(prefix + "step", steps);
        }
        String reason = report.reason();
        if (reason != null) {
            fields.put(prefix + "reason", SummaryText.truncate(reason, options));
        }
        return fields;
    }

    private static void putAttributes(Map<String, String> fields, List<StepResult> steps, PipelineOptions options) {
        String prefix = options.fieldPrefix();
        for (StepResult step : steps) {
            step.attributes().forEach((key, value) -> put(fields, prefix + key, value, options));
            RunReport nested = step.nested();
            if (nested != null) {
                nested.attributes().forEach((key, value) -> put(fields, prefix + key, value, options));
                putAttributes(fields, nested.steps(), options);
            }
        }
    }

    private static void put(Map<String, String> fields, String name, @Nullable Object value,
                            PipelineOptions options) {
        fields.put(name, SummaryText.truncate(Guard.text(value), options));
    }

}
