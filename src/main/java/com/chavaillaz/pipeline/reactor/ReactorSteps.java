package com.chavaillaz.pipeline.reactor;

import static java.util.Objects.requireNonNull;

import java.util.Map;

import org.jspecify.annotations.Nullable;
import org.reactivestreams.Subscription;
import reactor.core.CoreSubscriber;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Operators;
import reactor.util.context.Context;

import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.internal.SubscriptionScope;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Records the steps of a Reactor run.
 */
final class ReactorSteps {

    private ReactorSteps() {
    }

    /**
     * Records a step of a body at each subscription: started then, and ended by its first terminal signal. The step is
     * current while its publisher is built, subscribed and requested, not for the signals the publisher emits, and
     * its observers write their entries into the context it subscribes with. It starts even once its run ended, such
     * as to compensate its cancellation, missing from the summary then.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function building the publisher of the step
     * @param <T>     The type of the value of the step
     * @return The publisher of the step
     */
    static <T> Mono<T> record(RunJournal journal, String name, StepKind kind, Factory<T> factory) {
        return record(journal, name, kind, false, factory);
    }

    /**
     * Records a declared step, as a step of a body is, unless its run ended: only a value still on its way when the
     * run was cancelled reaches the step then, which fails with a CancellationException.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function building the publisher of the step
     * @param <T>     The type of the value of the step
     * @return The publisher of the step
     */
    static <T> Mono<T> recordDeclared(RunJournal journal, String name, StepKind kind, Factory<T> factory) {
        return record(journal, name, kind, true, factory);
    }

    private static <T> Mono<T> record(RunJournal journal, String name, StepKind kind, boolean declared,
                                      Factory<T> factory) {
        return Mono.defer(() -> {
            if (!journal.mayStart(kind)) {
                journal.notRun(name);
                return Mono.error(journal.stop(null));
            }
            StepRecord record = declared ? journal.startStep(name, kind) : journal.startStepAnyway(name, kind);
            Mono<T> built;
            ObservationScope scope = record.enter();
            try {
                built = requireNonNull(factory.create(record), "The step " + name + " gave no publisher");
            } catch (Throwable error) {
                throwIfFatal(journal, record, error);
                // As the operators of Reactor do for a checked exception thrown through Exceptions.propagate
                built = Mono.error(Exceptions.unwrap(error));
            } finally {
                scope.close();
            }
            Mono<T> source = built;
            Mono<T> current = Mono.fromDirect(subscriber -> {
                try {
                    new StepSubscriber<T>(Operators.toCoreSubscriber(subscriber), record).subscribe(source);
                } catch (Error error) {
                    // Reactor throws, rather than signals, an error the JVM cannot recover from
                    throwIfFatal(journal, record, error);
                    throw error;
                }
            });
            Mono<T> recorded = current
                    .doOnSuccess(value -> record.succeed())
                    .doOnError(record::end)
                    .doOnCancel(record::cancel)
                    .onErrorResume(error -> record.outcome() == StepOutcome.REJECTED && record.continuesRun(),
                            error -> Mono.empty());
            // Written last, for the operators above too: onErrorResume requests the publisher, whose code may run then
            Map<Object, Object> entries = record.contextEntries();
            return entries.isEmpty() ? recorded : recorded.contextWrite(context -> withEntries(context, entries));
        });
    }

    /**
     * Throws an error the JVM cannot recover from, as Reactor does, once the step and its run ended with it: no signal
     * would end them otherwise.
     *
     * @param journal The journal of the run
     * @param record  The step the error ends, if any
     * @param error   The exception caught
     */
    static void throwIfFatal(RunJournal journal, @Nullable StepRecord record, Throwable error) {
        if (Exceptions.isJvmFatal(error)) {
            if (record != null) {
                record.end(error);
            }
            journal.completeExceptionally(error);
            Exceptions.throwIfJvmFatal(error);
        }
    }

    private static Context withEntries(Context context, Map<Object, Object> entries) {
        Context written = context;
        for (Map.Entry<Object, Object> entry : entries.entrySet()) {
            Context before = written;
            written = Guard.get("write the context of the step",
                    () -> before.put(entry.getKey(), entry.getValue()), before);
        }
        return written;
    }

    /**
     * Subscribes to the publisher of a step with the step current, passing its signals on outside of it.
     *
     * @param <T> The type of the value of the step
     */
    private static final class StepSubscriber<T> implements CoreSubscriber<T> {

        private final CoreSubscriber<? super T> actual;
        private final SubscriptionScope scope;

        private StepSubscriber(CoreSubscriber<? super T> actual, StepRecord record) {
            this.actual = actual;
            this.scope = new SubscriptionScope(record);
        }

        void subscribe(Mono<T> source) {
            scope.subscribe(() -> source.subscribe(this));
        }

        @Override
        public Context currentContext() {
            return actual.currentContext();
        }

        @Override
        public void onSubscribe(Subscription subscription) {
            // Within the step, as the publisher may run its code once requested, such as Mono.fromCallable(...): so
            // is a later request, such as from an operator subscribing to the step before passing it any demand
            actual.onSubscribe(new StepSubscription(subscription, scope));
        }

        @Override
        public void onNext(T value) {
            scope.signal(() -> actual.onNext(value));
        }

        @Override
        public void onError(Throwable error) {
            scope.signal(() -> actual.onError(error));
        }

        @Override
        public void onComplete() {
            scope.signal(actual::onComplete);
        }

    }

    /**
     * Requests the values of the publisher of a step with the step current.
     *
     * @param upstream The subscription to the publisher of the step
     * @param scope    The scope making the step current
     */
    private record StepSubscription(Subscription upstream, SubscriptionScope scope) implements Subscription {

        @Override
        public void request(long n) {
            scope.request(() -> upstream.request(n));
        }

        @Override
        public void cancel() {
            upstream.cancel();
        }

    }

    /**
     * Builds the publisher of a step, given its record.
     *
     * @param <T> The type of the value of the step
     */
    @FunctionalInterface
    interface Factory<T> {

        Mono<T> create(StepRecord record) throws Exception;

    }

}
