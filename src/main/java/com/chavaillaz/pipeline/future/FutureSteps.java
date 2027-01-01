package com.chavaillaz.pipeline.future;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.BiConsumer;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * Records the steps of a run whose steps return a stage.
 */
final class FutureSteps {

    private FutureSteps() {
    }

    /**
     * Records a step: started and current while its function is called, then ended once its stage completes. A
     * rejection the run goes on after completes the future of the step with {@code null}.
     *
     * @param journal The journal of the run
     * @param name    The name of the step
     * @param kind    What the step does
     * @param factory The function starting the stage of the step
     * @param <T>     The type of the value of the step
     * @return The future of the step, completing as its stage did once the step is recorded
     */
    static <T extends @Nullable Object> CompletableFuture<T> record(RunJournal journal, String name, StepKind kind,
                                                                    Factory<T> factory) {
        if (journal.ended()) {
            return failedFuture(journal.endedBefore(name));
        }
        if (!journal.mayStart(kind)) {
            journal.notRun(name);
            return failedFuture(journal.stop(null));
        }
        StepRecord record;
        try {
            record = journal.startStep(name, kind);
        } catch (CancellationException ended) {
            // The run ended since it was checked, such as cancelled from another thread: the step is cancelled
            return failedFuture(ended);
        }
        CompletionStage<? extends T> stage;
        ObservationScope scope = record.enter();
        try {
            stage = requireNonNull(factory.create(record), () -> "The step " + name + " gave no stage");
        } catch (Throwable error) {
            // A CompletableFuture makes every exception a failure, even one the JVM cannot recover from, and so
            // does the step
            stage = failedFuture(error);
        } finally {
            scope.close();
        }
        CompletableFuture<T> recorded = new CompletableFuture<>();
        // Completed by the body, such as timed out, the future cancels the step and the run nested in it: completed
        // below, it finds the step ended already
        whenEnded(recorded, (value, error) -> record.cancel());
        whenEnded(stage, (value, failure) -> {
            try {
                if (failure == null) {
                    record.succeed();
                    recorded.complete(value);
                    return;
                }
                Throwable error = unwrap(failure);
                record.end(error);
                if (record.outcome() == StepOutcome.REJECTED && record.continuesRun()) {
                    recorded.complete(null);
                } else {
                    recorded.completeExceptionally(error);
                }
            } catch (Throwable unexpected) {
                // Such as an error of an observer the JVM cannot recover from: thrown out of this callback, it would
                // leave the step pending, and its run with it
                recorded.completeExceptionally(unexpected);
            }
        });
        return recorded;
    }

    /**
     * Calls back once a stage ended, as {@code whenComplete} does, but without the stage that method gives: it would
     * wrap the exception by writing it as text, and throw when the code of the exception fails.
     *
     * @param stage    The stage
     * @param callback The callback, given the value of the stage or the exception it completed with
     * @param <T>      The type of the value of the stage
     */
    static <T extends @Nullable Object> void whenEnded(CompletionStage<T> stage,
                                                       BiConsumer<? super T, ? super @Nullable Throwable> callback) {
        stage.handle((value, failure) -> {
            callback.accept(value, failure);
            return null;
        });
    }

    /**
     * Gives a stage ending as another one does, whose exception the stages depending on it {@link #failed(Throwable)
     * pass on as it is}.
     *
     * @param stage The stage
     * @param <T>   The type of the value of the stage
     * @return The stage ending with it
     */
    static <T extends @Nullable Object> CompletableFuture<T> passedOn(CompletableFuture<T> stage) {
        return stage.handle((value, error) -> error == null ? completedFuture(value) : FutureSteps.<T>failed(error))
                .thenCompose(Function.identity());
    }

    /**
     * Gives a stage failing with an exception which the stages depending on it pass on as it is, rather than wrap it:
     * an exception that fails to be written as text would leave them, and the run, pending.
     *
     * @param error The exception
     * @param <T>   The type of the value of the stage
     * @return The stage, whose exception {@link #unwrap(Throwable)} gives back
     */
    static <T extends @Nullable Object> CompletableFuture<T> failed(Throwable error) {
        return failedFuture(error instanceof CompletionException ? error : new CompletionException(null, error));
    }

    /**
     * Gives the exception a stage failed with, rather than the {@link CompletionException} a dependent stage wraps
     * it in.
     *
     * @param error The exception the stage completed with
     * @return The exception it carries
     */
    static Throwable unwrap(Throwable error) {
        Throwable cause = error instanceof CompletionException ? error.getCause() : null;
        return cause != null ? cause : error;
    }

    /**
     * Starts the stage of a step, given its record.
     *
     * @param <T> The type of the value of the step
     */
    @FunctionalInterface
    interface Factory<T extends @Nullable Object> {

        CompletionStage<? extends T> create(StepRecord record) throws Exception;

    }

}
