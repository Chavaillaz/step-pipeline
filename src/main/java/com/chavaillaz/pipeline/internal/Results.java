package com.chavaillaz.pipeline.internal;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.PipelineException;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepResult;

/**
 * Turns how a run ended into what its caller is given: the exceptions a run throws, and the reasons it shows.
 */
public final class Results {

    private Results() {
    }

    /**
     * Gives the exception an asynchronous run signals: the one a step was rejected or failed with, unchanged, and a
     * {@link RejectedException} for a check that did not hold.
     *
     * @param result How the run ended, unsuccessfully
     * @return The exception to signal
     */
    public static Throwable signal(PipelineResult<?> result) {
        RunReport report = result.report();
        return switch (result) {
            case PipelineResult.Failed<?> failed -> failed.error();
            case PipelineResult.Rejected<?> rejected -> {
                Throwable application = applicationRejection(report);
                yield application != null ? application : rejection(rejected, rejectionCause(report));
            }
            case PipelineResult.Succeeded<?> succeeded ->
                    throw new IllegalStateException("A run that succeeded signals no exception");
        };
    }

    /**
     * Gives the exception a run throws: the one a step was rejected or failed with, unchanged unless checked, which
     * a {@link RejectedException} or a {@link PipelineException} then carries as its cause.
     *
     * @param result How the run ended, unsuccessfully
     * @return The unchecked exception to throw
     * @throws Error When the run failed with an error, rethrown as is
     */
    public static RuntimeException unchecked(PipelineResult<?> result) {
        Throwable signal = signal(result);
        if (signal instanceof RuntimeException unchecked) {
            return unchecked;
        }
        if (signal instanceof Error error) {
            throw error;
        }
        RunReport report = result.report();
        if (result instanceof PipelineResult.Rejected<?> rejected) {
            return new RejectedException(message(report), rejected.reason(), signal, report);
        }
        return new PipelineException(message(report), signal, report);
    }

    /**
     * Describes a run and how it ended, for the message of the exception it throws.
     *
     * @param report What the run did
     * @return The description, such as {@code order-intake [ORD-4712] rejected by validate: amount must be positive}
     */
    public static String message(RunReport report) {
        String reason = report.reason();
        return SummaryText.headline(report) + (reason != null ? ": " + reason : "");
    }

    /**
     * Describes an exception: the simple name of its class, followed by its message, if any.
     *
     * @param error The exception
     * @return The description, such as {@code SocketTimeoutException: Read timed out}
     */
    public static String describe(Throwable error) {
        String message = messageOf(error);
        String type = error.getClass().getSimpleName();
        if (type.isEmpty()) {
            type = error.getClass().getName();
        }
        return message != null ? type + ": " + message : type;
    }

    /**
     * Gives why an exception rejects an input: the reason of a {@link RejectedException}, or the message of any
     * other exception, its description when it has none.
     *
     * @param rejection The exception
     * @return The reason
     */
    public static String reasonOf(Throwable rejection) {
        if (rejection instanceof RejectedException rejected) {
            return rejected.reason();
        }
        String message = messageOf(rejection);
        return message != null ? message : describe(rejection);
    }

    /**
     * Gives the exception a run was rejected with: the one of the application, otherwise a rejection a step threw.
     *
     * @param report What the run did
     * @return The exception, or {@code null} for a check that did not hold
     */
    static @Nullable Throwable rejectionError(RunReport report) {
        Throwable application = applicationRejection(report);
        return application != null ? application : rejectionCause(report);
    }

    /**
     * Gives the steps that decided how a run ended, each followed by the steps deciding how the run it nested ended:
     * {@code validate/amount}.
     *
     * @param report What the run did
     * @return The paths of the deciding steps, none when the run succeeded or ended outside of its steps
     */
    static List<String> decidingPaths(RunReport report) {
        Set<String> paths = new LinkedHashSet<>();
        for (StepResult step : report.decidingSteps()) {
            RunReport nested = step.nested();
            List<String> within = nested != null ? decidingPaths(nested) : List.of();
            if (within.isEmpty()) {
                paths.add(step.name());
            } else {
                within.forEach(path -> paths.add(step.name() + "/" + path));
            }
        }
        return List.copyOf(paths);
    }

    /**
     * Joins the reasons of rejected steps, along with a reason of the run itself.
     *
     * @param rejections The rejected steps
     * @param extra      A reason given outside of the steps, if any
     * @return The distinct reasons separated by semicolons, or {@code null} without any
     */
    public static @Nullable String reasons(List<StepResult> rejections, @Nullable String extra) {
        Set<String> reasons = new LinkedHashSet<>();
        for (StepResult rejection : rejections) {
            String reason = rejection.reason();
            if (reason != null) {
                reasons.add(reason);
            }
        }
        if (extra != null) {
            reasons.add(extra);
        }
        return reasons.isEmpty() ? null : String.join("; ", reasons);
    }

    private static @Nullable String messageOf(Throwable error) {
        try {
            return error.getMessage();
        } catch (RuntimeException failing) {
            return null;
        }
    }

    /**
     * Finds the exception of the application a rejection was thrown with, which the run throws unchanged.
     */
    private static @Nullable Throwable applicationRejection(RunReport report) {
        Throwable error = report.error();
        if (error != null && !(error instanceof RejectedException)) {
            return error;
        }
        for (StepResult rejection : report.rejections()) {
            Throwable stepError = rejection.error();
            if (stepError != null && !(stepError instanceof RejectedException)) {
                return stepError;
            }
        }
        return null;
    }

    /**
     * Finds the rejection a step threw, which the exception of the run carries as its cause.
     */
    private static @Nullable Throwable rejectionCause(RunReport report) {
        Throwable error = report.error();
        if (error instanceof RejectedException && !(error instanceof StopSignal)) {
            return error;
        }
        for (StepResult rejection : report.rejections()) {
            Throwable stepError = rejection.error();
            if (stepError instanceof RejectedException && !(stepError instanceof StopSignal)) {
                return stepError;
            }
        }
        return null;
    }

    private static RejectedException rejection(PipelineResult.Rejected<?> rejected, @Nullable Throwable cause) {
        RunReport report = rejected.report();
        return new RejectedException(message(report), rejected.reason(), cause, report);
    }

}
