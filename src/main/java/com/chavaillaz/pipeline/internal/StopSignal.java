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

    StopSignal(@Nullable String reason) {
        super(reason != null ? reason : "An earlier step rejected the input",
                reason != null ? reason : "rejected", false);
    }

}
