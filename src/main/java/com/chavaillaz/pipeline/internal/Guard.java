package com.chavaillaz.pipeline.internal;

import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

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
     * Gives the value of a supplier, or the fallback when it fails.
     *
     * @param what     What the supplier does, completing "Could not ..."
     * @param supplier The supplier
     * @param fallback The value given when it fails
     * @param <T>      The type of the value
     * @return The value supplied, or the fallback
     */
    public static <T> T get(String what, Supplier<? extends T> supplier, T fallback) {
        try {
            T value = supplier.get();
            return value != null ? value : fallback;
        } catch (Throwable error) {
            warn(what, error);
            return fallback;
        }
    }

    /**
     * Logs the failure of what only observes a run, rethrowing it when the JVM cannot go on.
     *
     * @param what  What failed, completing "Could not ..."
     * @param error The exception it failed with
     */
    public static void warn(String what, Throwable error) {
        rethrowFatal(error);
        try {
            log.warn("Could not {}", what, error);
        } catch (Throwable ignored) {
            // The logging itself failing leaves nothing else to report it with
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
