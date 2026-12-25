package com.chavaillaz.pipeline.internal;

import static java.util.Objects.requireNonNull;
import static java.util.Objects.requireNonNullElse;

import java.io.PrintWriter;
import java.io.Writer;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Supplier;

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
        String message = read(error::getMessage);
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
        String reason = read(rejection instanceof RejectedException rejected
                ? rejected::reason
                : rejection::getMessage);
        return reason != null ? reason : describe(rejection);
    }

    /**
     * Gives an exception that a logger or a tracer can read, as they take its texts and those of its causes from the
     * code of these exceptions: the one given or, when that code fails, one made of the description and the stack
     * trace of each.
     *
     * @param error The exception
     * @return The exception to give them
     */
    public static Throwable readable(Throwable error) {
        List<Throwable> chain = chainOf(error);
        try (PrintWriter nowhere = new PrintWriter(Writer.nullWriter())) {
            // Some read the message of each exception, others print the whole
            chain.forEach(each -> nowhere.println(each.getMessage()));
            error.printStackTrace(nowhere);
            return error;
        } catch (Throwable failing) {
            Guard.rethrowUnrecoverable(failing);
            Throwable described = null;
            for (Throwable each : chain.reversed()) {
                described = new Throwable(describe(each), described);
                described.setStackTrace(requireNonNullElse(read(each::getStackTrace), new StackTraceElement[0]));
            }
            return requireNonNull(described);
        }
    }

    /**
     * Gives an exception and its causes, up to the one whose code fails to give the next.
     *
     * @param error The exception
     * @return The exceptions, each followed by its cause
     */
    public static List<Throwable> chainOf(Throwable error) {
        List<Throwable> chain = new ArrayList<>();
        Throwable current = error;
        // Bounded, as a chain of causes can loop back on itself
        while (current != null && chain.size() < 64) {
            chain.add(current);
            current = read(current::getCause);
        }
        return chain;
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

    /**
     * Reads what an exception says of itself, which its own code gives, and may fail to.
     */
    private static <T> @Nullable T read(Supplier<? extends @Nullable T> given) {
        try {
            return given.get();
        } catch (Throwable failing) {
            Guard.rethrowUnrecoverable(failing);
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
