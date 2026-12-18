package com.chavaillaz.pipeline.summary;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;

/**
 * Keeps the report of each run in place of its summary, for a test to assert on what the runs did. Runs may end on
 * several threads at once.
 */
public final class RecordingWriter implements SummaryWriter {

    private final List<RunReport> reports = new CopyOnWriteArrayList<>();

    /**
     * Creates a writer that kept no report yet.
     */
    public RecordingWriter() {
        // Nothing to set up: the list of reports starts empty
    }

    @Override
    public void write(RunReport report) {
        reports.add(requireNonNull(report, "report"));
    }

    /**
     * Gives the reports kept.
     *
     * @return A copy of the reports, in the order the runs ended
     */
    public List<RunReport> reports() {
        return List.copyOf(reports);
    }

    /**
     * Gives the report of the only run that ended.
     *
     * @return The report
     * @throws IllegalStateException If no run ended, or several did, its message giving their summaries
     */
    public RunReport single() {
        List<RunReport> kept = reports();
        if (kept.size() != 1) {
            throw new IllegalStateException("Expected the report of one run but found " + kept.size()
                    + kept.stream()
                    .map(report -> "\n  " + report.summary(PipelineOptions.defaults()))
                    .collect(joining()));
        }
        return kept.getFirst();
    }

    /**
     * Forgets the reports kept, such as between two tests sharing the writer.
     */
    public void clear() {
        reports.clear();
    }

}
