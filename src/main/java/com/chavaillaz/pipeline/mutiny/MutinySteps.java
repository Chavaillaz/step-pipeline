package com.chavaillaz.pipeline.mutiny;

import static java.util.Objects.requireNonNull;

import io.smallrye.mutiny.Context;
import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.infrastructure.Infrastructure;
import io.smallrye.mutiny.operators.AbstractUni;
import io.smallrye.mutiny.subscription.UniSubscriber;
import io.smallrye.mutiny.subscription.UniSubscription;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.internal.SubscriptionScope;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Records the steps of a Mutiny run.
 */
final class MutinySteps {

    private MutinySteps() {
    }

    /**
     * Records a step of a body at each subscription: started then, and ended by its first terminal event. The step is
     * current while its publisher is built and subscribed, not for the events the publisher emits. It starts even
     * once its run ended, such as to compensate its cancellation, missing from the summary then.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function building the publisher of the step
     * @param <T>     The type of the item of the step
     * @return The publisher of the step
     */
    static <T extends @Nullable Object> Uni<T> record(RunJournal journal, String name, StepKind kind,
                                                      Factory<T> factory) {
        return record(journal, name, kind, false, factory);
    }

    /**
     * Records a declared step, as a step of a body is, unless its run ended: only an item still on its way when the
     * run was cancelled reaches the step then, which fails with a CancellationException.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function building the publisher of the step
     * @param <T>     The type of the item of the step
     * @return The publisher of the step
     */
    static <T extends @Nullable Object> Uni<T> recordDeclared(RunJournal journal, String name, StepKind kind,
                                                              Factory<T> factory) {
        return record(journal, name, kind, true, factory);
    }

    private static <T extends @Nullable Object> Uni<T> record(RunJournal journal, String name, StepKind kind,
                                                              boolean declared, Factory<T> factory) {
        return Uni.createFrom().deferred(() -> {
            if (!journal.mayStart(kind)) {
                journal.notRun(name);
                return Uni.createFrom().failure(journal.stop(null));
            }
            StepRecord record = declared ? journal.startStep(name, kind) : journal.startStepAnyway(name, kind);
            Uni<T> built;
            ObservationScope scope = record.enter();
            try {
                built = requireNonNull(factory.create(record), "The step " + name + " gave no publisher");
            } catch (Throwable error) {
                // Mutiny makes every exception a failure, even one the JVM cannot recover from, and so does the step
                built = Uni.createFrom().failure(error);
            } finally {
                scope.close();
            }
            return currentWhileSubscribed(built, record)
                    .onTermination().invoke((item, failure, cancelled) -> {
                        if (Boolean.TRUE.equals(cancelled)) {
                            record.cancel();
                        } else if (failure != null) {
                            record.end(failure);
                        } else {
                            record.succeed();
                        }
                    })
                    .onFailure(error -> record.outcome() == StepOutcome.REJECTED && record.continuesRun())
                    .recoverWithNull();
        });
    }

    /**
     * Makes a step current while its publisher is subscribed, for the code the publisher runs then, such as the
     * supplier of {@code Uni.createFrom().item(...)}.
     */
    private static <T extends @Nullable Object> Uni<T> currentWhileSubscribed(Uni<T> source, StepRecord record) {
        return Infrastructure.onUniCreation(new AbstractUni<T>() {

            @Override
            public void subscribe(UniSubscriber<? super T> subscriber) {
                new StepSubscriber<T>(subscriber, record).subscribe(source);
            }

        });
    }

    /**
     * Subscribes to the publisher of a step with the step current, passing its events on outside of it.
     *
     * @param <T> The type of the item of the step
     */
    private static final class StepSubscriber<T extends @Nullable Object> implements UniSubscriber<T> {

        private final UniSubscriber<? super T> actual;
        private final SubscriptionScope scope;

        private StepSubscriber(UniSubscriber<? super T> actual, StepRecord record) {
            this.actual = actual;
            this.scope = new SubscriptionScope(record);
        }

        void subscribe(Uni<T> source) {
            scope.subscribe(() -> AbstractUni.subscribe(source, this));
        }

        @Override
        public Context context() {
            return actual.context();
        }

        @Override
        public void onSubscribe(UniSubscription subscription) {
            actual.onSubscribe(subscription);
        }

        @Override
        public void onItem(T item) {
            scope.signal(() -> actual.onItem(item));
        }

        @Override
        public void onFailure(Throwable failure) {
            scope.signal(() -> actual.onFailure(failure));
        }

    }

    /**
     * Builds the publisher of a step, given its record.
     *
     * @param <T> The type of the item of the step
     */
    @FunctionalInterface
    interface Factory<T extends @Nullable Object> {

        Uni<T> create(StepRecord record) throws Exception;

    }

}
