package com.chavaillaz.pipeline.internal;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.RejectedException;

/**
 * Ends a run whose input was rejected: thrown by a check that did not hold, or by a step that cannot run after a
 * rejection, the rejections being recorded already. Without stack trace, as it only carries an expected outcome.
 */
final class StopSignal extends RejectedException {

    @Serial
    private static final long serialVersionUID = 1L;

    // Only compared, which spares a dependency on the journal creating the exception
    private final transient Object run;

    StopSignal(Object run, @Nullable String reason) {
        super(reason != null ? reason : "An earlier step rejected the input",
                reason != null ? reason : "rejected", false);
        this.run = run;
    }

    /**
     * Tells whether the exception ends the run given, rather than another one its body called without nesting it.
     *
     * @param other The journal of the run
     * @return {@code true} when the run is the one whose input was rejected
     */
    boolean ends(Object other) {
        return run == other;
    }

}
