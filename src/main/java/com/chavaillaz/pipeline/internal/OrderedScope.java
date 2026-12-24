package com.chavaillaz.pipeline.internal;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The scope of an observation to close only once those opened within it are closed, such as the one of the span of a
 * call: closed before them, it would leave a span on the thread.
 */
public interface OrderedScope extends ObservationScope {

    /**
     * Tells whether the scope can be closed, none of those opened within it being open any more.
     *
     * @return {@code true} when it can, {@code false} in doubt
     */
    boolean isInnermost();

    /**
     * Makes what was current before the scope was opened current again for a while, the scope staying open.
     *
     * @return The scope to close on this same thread to give back what is current now
     */
    ObservationScope outside();

}
