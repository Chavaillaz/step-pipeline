package com.chavaillaz.pipeline;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import com.chavaillaz.pipeline.summary.SummaryWriter;

/**
 * Keeps the reports of the runs, in place of their summaries.
 */
public final class RecordingWriter implements SummaryWriter {

    private final List<RunReport> reports = new CopyOnWriteArrayList<>();

    @Override
    public void write(RunReport report) {
        reports.add(report);
    }

    /**
     * Gives the reports written.
     *
     * @return The reports, in the order they were written
     */
    public List<RunReport> reports() {
        return reports;
    }

    /**
     * Gives the only report written.
     *
     * @return The report
     */
    public RunReport single() {
        if (reports.size() != 1) {
            throw new AssertionError("Expected one report but found " + reports.size() + ": " + reports);
        }
        return reports.getFirst();
    }

    /**
     * Gives the options writing to this recorder, with a ticker moved by the test.
     *
     * @param ticker The source of time
     * @return The options
     */
    public PipelineOptions options(ManualTicker ticker) {
        return PipelineOptions.builder()
                .summaryWriter(this)
                .ticker(ticker)
                .build();
    }

}
