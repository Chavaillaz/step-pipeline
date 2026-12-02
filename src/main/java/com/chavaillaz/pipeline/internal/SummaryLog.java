package com.chavaillaz.pipeline.internal;

import static java.util.stream.Collectors.joining;

import java.util.LinkedHashMap;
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
        Level level = options.level(report.outcome());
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
                event = event.setCause(error);
            }
            event.log(message);
        } finally {
            fields.close();
        }
    }

    /**
     * Gives the fields of the summary event: the attributes of the run and of its steps, then the fields describing
     * the run, which win over an attribute of the same name.
     *
     * @param report  What the run did
     * @param options The prefix of the fields, and the length kept of their values
     * @return The fields, by name
     */
    static Map<String, String> fields(RunReport report, PipelineOptions options) {
        String prefix = options.fieldPrefix();
        Map<String, String> fields = new LinkedHashMap<>();
        report.attributes().forEach((key, value) -> put(fields, prefix + key, value, options));
        for (StepResult step : report.steps()) {
            step.attributes().forEach((key, value) -> put(fields, prefix + key, value, options));
        }
        fields.put(prefix + "name", report.pipeline());
        String key = report.key();
        if (key != null) {
            fields.put(prefix + "key", key);
        }
        fields.put(prefix + "outcome", report.outcome().name());
        fields.put(prefix + "duration", String.valueOf(report.duration().toMillis()));
        String steps = report.decidingSteps().stream()
                .map(StepResult::name)
                .distinct()
                .collect(joining(","));
        if (!steps.isEmpty()) {
            fields.put(prefix + "step", steps);
        }
        String reason = report.reason();
        if (reason != null) {
            fields.put(prefix + "reason", SummaryText.truncate(reason, options));
        }
        return fields;
    }

    private static void put(Map<String, String> fields, String name, @Nullable Object value,
                            PipelineOptions options) {
        fields.put(name, SummaryText.truncate(SummaryText.text(value), options));
    }

}
