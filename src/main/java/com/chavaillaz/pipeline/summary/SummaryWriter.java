package com.chavaillaz.pipeline.summary;

import com.chavaillaz.pipeline.RunReport;

/**
 * Writes the summary of each run, in place of the line logged through SLF4J, such as to send it elsewhere, its text
 * given by {@link RunReport#summary(com.chavaillaz.pipeline.PipelineOptions)}.
 * <p>
 * A writer that throws fails no run: the exception is logged, and the run ends as it would have.
 */
@FunctionalInterface
public interface SummaryWriter {

    /**
     * Writes the summary of a run, once it ended.
     *
     * @param report What the run did
     */
    void write(RunReport report);

}
