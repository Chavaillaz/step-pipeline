package com.chavaillaz.pipeline.reactor;

import static java.util.Objects.requireNonNull;

import java.util.Map;

import org.jspecify.annotations.Nullable;
import reactor.core.Exceptions;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Records the steps of a Reactor run.
 */
final class ReactorSteps {

    private ReactorSteps() {
    }

    /**
     * Records a step at each subscription: started then, current while its publisher is built and subscribed, its
     * observers writing their entries into the context it subscribes with, and ended by its first terminal signal.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function building the publisher of the step
     * @param <T>     The type of the value of the step
     * @return The publisher of the step
     */
    static <T> Mono<T> record(RunJournal journal, String name, StepKind kind, Factory<T> factory) {
        return Mono.defer(() -> {
            if (!journal.mayStart(kind)) {
                journal.notRun(name);
                return Mono.error(journal.stop(null));
            }
            StepRecord record = journal.startStep(name, kind);
            Mono<T> built;
            ObservationScope scope = record.enter();
            try {
                built = requireNonNull(factory.create(record), "The step " + name + " gave no publisher");
            } catch (Throwable error) {
                throwIfFatal(journal, record, error);
                built = Mono.error(error);
            } finally {
                scope.close();
            }
            Mono<T> source = built;
            Mono<T> current = Mono.fromDirect(subscriber -> {
                ObservationScope subscription = record.enter();
                try {
                    source.subscribe(subscriber);
                } catch (Error error) {
                    // Reactor throws, rather than signals, an error the JVM cannot recover from
                    throwIfFatal(journal, record, error);
                    throw error;
                } finally {
                    subscription.close();
                }
            });
            Map<Object, Object> entries = record.contextEntries();
            if (!entries.isEmpty()) {
                current = current.contextWrite(context -> withEntries(context, entries));
            }
            return current
                    .doOnSuccess(value -> record.succeed())
                    .doOnError(record::end)
                    .doOnCancel(record::cancel)
                    .onErrorResume(error -> record.outcome() == StepOutcome.REJECTED && record.continuesRun(),
                            error -> Mono.empty());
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
            written = written.put(entry.getKey(), entry.getValue());
        }
        return written;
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
