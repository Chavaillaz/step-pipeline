package com.chavaillaz.pipeline;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

/**
 * Thrown by a run that failed with a checked exception, which it carries as its cause.
 */
public class PipelineException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * The report of the run, left out of the serialized form.
     */
    private final transient @Nullable RunReport report;

    /**
     * Creates an exception thrown by a run.
     *
     * @param message The description of the run and of how it ended, if any
     * @param cause   The exception the run ended with
     * @param report  The report of the run, if known
     */
    public PipelineException(@Nullable String message, @Nullable Throwable cause, @Nullable RunReport report) {
        super(message, cause);
        this.report = report;
    }

    /**
     * Creates an exception, with its stack trace left out when it only signals an expected outcome.
     *
     * @param message            The description of what happened
     * @param cause              The exception it was caused by, if any
     * @param report             The report of the run, if known
     * @param writableStackTrace Whether the stack trace is filled in
     */
    protected PipelineException(String message, @Nullable Throwable cause, @Nullable RunReport report,
                                boolean writableStackTrace) {
        super(message, cause, true, writableStackTrace);
        this.report = report;
    }

    /**
     * Gives the report of the run, unless this exception was deserialized or thrown outside of a run.
     *
     * @return The report, or {@code null}
     */
    public @Nullable RunReport report() {
        return report;
    }

}
