package com.chavaillaz.pipeline;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

/**
 * Rejects the input of a run: thrown by a step to refuse it, and by a run that a step rejected.
 * <p>
 * A rejection is an expected outcome, such as a rule the input breaks, rather than an error: the summary of the run
 * carries no stack trace for it, and observers do not mark it as an error.
 */
public class RejectedException extends PipelineException {

    @Serial
    private static final long serialVersionUID = 1L;

    /**
     * Why the input was refused, if known.
     */
    private final @Nullable String reason;

    /**
     * Creates the exception a step throws to refuse its input.
     *
     * @param reason Why the input is refused, shown in the summary of the run, or {@code null} when not known, the type
     *               of the exception being shown instead
     */
    public RejectedException(@Nullable String reason) {
        super(reason, null, null);
        this.reason = reason;
    }

    /**
     * Creates the exception thrown by a run that a step rejected.
     *
     * @param message The description of the run and of its rejections
     * @param reason  Why the input was refused, if known
     * @param cause   The exception the input was rejected with, if any
     * @param report  The report of the run
     */
    public RejectedException(String message, @Nullable String reason, @Nullable Throwable cause,
                             @Nullable RunReport report) {
        super(message, cause, report);
        this.reason = reason;
    }

    /**
     * Creates a rejection, with its stack trace left out when it only signals the outcome of a check.
     *
     * @param message            The description of the rejection
     * @param reason             Why the input was refused, if known
     * @param writableStackTrace Whether the stack trace is filled in
     */
    protected RejectedException(String message, @Nullable String reason, boolean writableStackTrace) {
        super(message, null, null, writableStackTrace);
        this.reason = reason;
    }

    /**
     * Gives why the input was refused, which the exception thrown by a run always says.
     *
     * @return The reason, as the step gave it, or {@code null} when it gave none
     */
    public @Nullable String reason() {
        return reason;
    }

}
