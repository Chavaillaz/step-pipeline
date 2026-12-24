package com.chavaillaz.pipeline.internal;

import java.util.concurrent.atomic.AtomicReferenceFieldUpdater;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Makes a step current while its publisher is subscribed or requested, except for the signals the publisher emits
 * meanwhile: they reach the next operators outside the step, as later signals do.
 */
public final class SubscriptionScope {

    private static final AtomicReferenceFieldUpdater<SubscriptionScope, @Nullable Thread> ACTIVE =
            AtomicReferenceFieldUpdater.newUpdater(SubscriptionScope.class, Thread.class, "active");

    private final StepRecord record;
    // Set while subscribing or requesting, so that the signals of other threads, or later ones, pass straight on
    private volatile @Nullable Thread active;
    private StepRecord.@Nullable Scope scope;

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
        active = Thread.currentThread();
        within(subscription);
    }

    /**
     * Requests values of the publisher of the step, the step current meanwhile: the publisher may run its code then,
     * such as {@code Mono.fromCallable(...)}, even once subscribed.
     *
     * @param request The code requesting the values
     */
    public void request(Runnable request) {
        Thread current = Thread.currentThread();
        if (active == current || !ACTIVE.compareAndSet(this, null, current)) {
            // Within the subscription or one of its signals, or while another thread subscribes or requests
            request.run();
            return;
        }
        within(request);
    }

    /**
     * Passes a signal of the publisher on, outside the step. The scope of the step is not closed for it, as the
     * publisher may emit from within a scope of its own, such as the one of the span of a call, still to be closed.
     *
     * @param signal The code passing the signal on to the next operators
     */
    public void signal(Runnable signal) {
        StepRecord.Scope open = active == Thread.currentThread() ? scope : null;
        if (open == null) {
            signal.run();
            return;
        }
        ObservationScope outside = open.outside();
        scope = null;
        try {
            signal.run();
        } finally {
            scope = open;
            outside.close();
        }
    }

    private void within(Runnable action) {
        try {
            scope = record.enter();
            action.run();
        } finally {
            // Left before another thread may request, as it then puts its own scope in its place
            leave();
            active = null;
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
