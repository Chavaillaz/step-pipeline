package com.chavaillaz.pipeline.internal;

import java.util.Map;

import org.slf4j.MDC;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Carries the fields of MDC on the thread of a run to the thread running one of its steps, such as those of the
 * request the run serves, so that the step logs there as it would on the thread of the run.
 */
public final class Handoff {

    private final Map<String, String> fields;

    private Handoff(Map<String, String> fields) {
        this.fields = fields;
    }

    /**
     * Captures the fields of MDC on this thread.
     *
     * @return The fields captured
     */
    public static Handoff capture() {
        return new Handoff(Guard.get("copy MDC", MDC::getCopyOfContextMap, Map.of()));
    }

    /**
     * Makes a step the one running on this thread, with the fields captured in MDC in place of those of the thread.
     *
     * @param record The step
     * @return The scope to close on this same thread, giving the thread back its own fields
     */
    public ObservationScope enter(StepRecord record) {
        ObservationScope mdc = Mdc.replace(fields);
        ObservationScope step = record.enter();
        return () -> {
            step.close();
            mdc.close();
        };
    }

}
