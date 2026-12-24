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

    private static final String RESTORE = "restore MDC";

    private Mdc() {
    }

    /**
     * Puts entries in MDC.
     *
     * @param entries The entries, a {@code null} value removing its key
     * @return The scope restoring the values the entries replaced, or removing them
     */
    static Entries put(Map<String, ? extends @Nullable String> entries) {
        if (entries.isEmpty()) {
            return Entries.NONE;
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
            return Entries.NONE;
        }
        return new Entries(previous);
    }

    /**
     * Replaces the whole MDC of this thread for a while.
     *
     * @param entries The entries MDC holds then
     * @return The scope giving back the entries it held before
     */
    static ObservationScope replace(Map<String, String> entries) {
        Map<String, String> previous = Guard.get("copy MDC", MDC::getCopyOfContextMap, Map.of());
        try {
            MDC.setContextMap(entries);
        } catch (RuntimeException error) {
            Guard.run(RESTORE, () -> MDC.setContextMap(previous));
            Guard.warn("put the fields of the run in MDC", error);
            return ObservationScope.noop();
        }
        return () -> Guard.run(RESTORE, () -> MDC.setContextMap(previous));
    }

    private static void restore(Map<String, @Nullable String> previous) {
        Guard.run(RESTORE, () -> previous.forEach((key, value) -> {
            if (value == null) {
                MDC.remove(key);
            } else {
                MDC.put(key, value);
            }
        }));
    }

    /**
     * Entries put in MDC until closed.
     *
     * @param previous The values they replaced, {@code null} for a key they added
     */
    record Entries(Map<String, @Nullable String> previous) implements ObservationScope {

        private static final Entries NONE = new Entries(Map.of());

        @Override
        public void close() {
            restore(previous);
        }

        /**
         * Puts the values the entries replaced again for a while.
         *
         * @return The scope giving back the values the entries have now
         */
        ObservationScope outside() {
            return put(previous);
        }

    }

}
