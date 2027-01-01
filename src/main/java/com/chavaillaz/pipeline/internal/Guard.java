package com.chavaillaz.pipeline.internal;

import java.util.function.Supplier;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.chavaillaz.pipeline.Note;

/**
 * Runs what only observes a run, such as an observer or the summary, so that its failure never fails the run: the
 * exception is logged at {@code WARN}, and the run carries on.
 */
public final class Guard {

    private static final Logger log = LoggerFactory.getLogger(Guard.class);

    private Guard() {
    }

    /**
     * Runs an action, logging its failure.
     *
     * @param what   What the action does, completing "Could not ..."
     * @param action The action
     */
    public static void run(String what, Runnable action) {
        try {
            action.run();
        } catch (Throwable error) {
            warn(what, error);
        }
    }

    /**
     * Gives the value of a supplier, or the fallback when it fails or gives {@code null}.
     *
     * @param what     What the supplier does, completing "Could not ..."
     * @param supplier The supplier
     * @param fallback The value given instead, which may be {@code null}
     * @param <T>      The type of the value
     * @return The value supplied, or the fallback
     */
    public static <T extends @Nullable Object> T get(String what, Supplier<? extends T> supplier, T fallback) {
        try {
            T value = supplier.get();
            return value != null ? value : fallback;
        } catch (Throwable error) {
            warn(what, error);
            return fallback;
        }
    }

    /**
     * Writes a value of the application as text. When the code of the value fails, it costs its own place only,
     * wherever it is shown.
     *
     * @param value The value of an attribute, or a note
     * @return The value as text, or the exception it failed with between angle brackets
     */
    public static String text(@Nullable Object value) {
        try {
            String text = value instanceof Note note ? note.message() : String.valueOf(value);
            // Nothing keeps toString() from returning null
            return text != null ? text : "null";
        } catch (Throwable error) {
            rethrowUnrecoverable(error);
            return "<" + Results.describe(error) + ">";
        }
    }

    /**
     * Logs the failure of what only observes a run, rethrowing it when the JVM cannot go on.
     *
     * @param what  What failed, completing "Could not ..."
     * @param error The exception it failed with
     */
    public static void warn(String what, Throwable error) {
        rethrowUnrecoverable(error);
        try {
            log.warn("Could not {}", what, Results.readable(error));
        } catch (Throwable ignored) {
            // The logging itself failing leaves nothing else to report it with
        }
    }

    /**
     * Rethrows an error of what only observes a run when the JVM cannot recover from it. It does from an overflowed
     * stack, such as by two objects writing each other as text: the stack is whole again once the error is caught.
     *
     * @param error The exception caught
     */
    static void rethrowUnrecoverable(Throwable error) {
        if (!(error instanceof StackOverflowError)) {
            rethrowFatal(error);
        }
    }

    /**
     * Rethrows an error the JVM cannot recover from, such as running out of memory.
     *
     * @param error The exception caught
     */
    public static void rethrowFatal(Throwable error) {
        if (error instanceof VirtualMachineError fatal) {
            throw fatal;
        }
    }

}
