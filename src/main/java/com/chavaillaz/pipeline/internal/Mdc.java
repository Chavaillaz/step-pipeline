package com.chavaillaz.pipeline.internal;

import java.util.LinkedHashMap;
import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Puts entries in MDC for a while, restoring the values they replaced afterward.
 */
final class Mdc {

    private Mdc() {
    }

    /**
     * Puts entries in MDC.
     *
     * @param entries The entries, a {@code null} value removing its key
     * @return The scope restoring the values the entries replaced, or removing them
     */
    static ObservationScope put(Map<String, ? extends @Nullable String> entries) {
        if (entries.isEmpty()) {
            return ObservationScope.noop();
        }
        Map<String, @Nullable String> previous = new LinkedHashMap<>();
        try {
            entries.forEach((key, value) -> {
                previous.put(key, MDC.get(key));
                if (value == null) {
                    MDC.remove(key);
                } else {
                    MDC.put(key, value);
                }
            });
        } catch (RuntimeException error) {
            restore(previous);
            Guard.warn("put the fields of the run in MDC", error);
            return ObservationScope.noop();
        }
        return () -> restore(previous);
    }

    private static void restore(Map<String, @Nullable String> previous) {
        Guard.run("restore MDC", () -> previous.forEach((key, value) -> {
            if (value == null) {
                MDC.remove(key);
            } else {
                MDC.put(key, value);
            }
        }));
    }

}
