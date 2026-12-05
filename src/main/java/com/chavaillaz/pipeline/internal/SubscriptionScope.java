package com.chavaillaz.pipeline.internal;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Makes a step current while its publisher is subscribed, except for the signals the publisher emits meanwhile: they
 * reach the next operators outside the step, as later signals do.
 */
public final class SubscriptionScope {

    private final StepRecord record;
    // Set while subscribing, so that the signals of other threads, or later ones, pass straight on
    private volatile @Nullable Thread subscribing;
    private @Nullable ObservationScope scope;

    /**
     * Creates the scope of a subscription.
     *
     * @param record The step whose publisher is subscribed
     */
    public SubscriptionScope(StepRecord record) {
        this.record = record;
    }

    /**
     * Subscribes to the publisher of the step, the step current meanwhile.
     *
     * @param subscription The code subscribing
     */
    public void subscribe(Runnable subscription) {
        scope = record.enter();
        subscribing = Thread.currentThread();
        try {
            subscription.run();
        } finally {
            subscribing = null;
            leave();
        }
    }

    /**
     * Passes a signal of the publisher on, outside the step.
     *
     * @param signal The code passing the signal on to the next operators
     */
    public void signal(Runnable signal) {
        if (subscribing != Thread.currentThread() || scope == null) {
            signal.run();
            return;
        }
        leave();
        try {
            signal.run();
        } finally {
            scope = record.enter();
        }
    }

    private void leave() {
        ObservationScope open = scope;
        if (open != null) {
            scope = null;
            open.close();
        }
    }

}
