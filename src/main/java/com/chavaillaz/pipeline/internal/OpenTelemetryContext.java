package com.chavaillaz.pipeline.internal;

import io.opentelemetry.context.Context;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The context of OpenTelemetry on a thread, for code running with or without OpenTelemetry in the application.
 */
public final class OpenTelemetryContext {

    private static final boolean PRESENT = isPresent();

    private OpenTelemetryContext() {
    }

    /**
     * Gives the context current on this thread.
     *
     * @return The context, or {@code null} without OpenTelemetry
     */
    public static @Nullable Object current() {
        return PRESENT ? Context.current() : null;
    }

    /**
     * Makes a context current on this thread.
     *
     * @param context The context, as {@link #current()} gave it
     * @return The scope to close on this same thread
     */
    public static ObservationScope makeCurrent(@Nullable Object context) {
        return context == null ? ObservationScope.noop() : ((Context) context).makeCurrent()::close;
    }

    private static boolean isPresent() {
        try {
            Context.current();
            return true;
        } catch (LinkageError absent) {
            return false;
        }
    }

}
