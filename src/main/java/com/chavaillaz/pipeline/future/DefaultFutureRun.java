package com.chavaillaz.pipeline.future;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.CompletableFuture.failedFuture;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepSupplier;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;

/**
 * The run a body whose steps return a stage records its steps through.
 */
final class DefaultFutureRun implements FutureRun {

    private final RunJournal journal;

    DefaultFutureRun(RunJournal journal) {
        this.journal = journal;
    }

    @Override
    public String pipeline() {
        return journal.pipeline();
    }

    @Override
    public void key(Object key) {
        journal.key(key);
    }

    @Override
    public <T extends @Nullable Object> CompletableFuture<T> step(String name,
                                                                  StepSupplier<? extends CompletionStage<T>, ?> step) {
        requireName(name, "step");
        requireNonNull(step, "step");
        return FutureSteps.record(journal, name, StepKind.ACTION, record -> step.get());
    }

    @Override
    public <T extends @Nullable Object> CompletableFuture<T> rule(String name,
                                                                  StepSupplier<? extends CompletionStage<T>, ?> rule) {
        requireName(name, "rule");
        requireNonNull(rule, "rule");
        return FutureSteps.record(journal, name, StepKind.RULE, record -> rule.get());
    }

    @Override
    public CompletableFuture<Boolean> check(String name, StepCondition<?> condition, String reason) {
        requireName(name, "check");
        requireNonNull(condition, "condition");
        requireNonNull(reason, "reason");
        CompletableFuture<@Nullable Boolean> checked = FutureSteps.record(journal, name, StepKind.RULE, record -> {
            if (condition.test()) {
                return completedFuture(Boolean.TRUE);
            }
            record.reject(reason);
            return record.continuesRun() ? completedFuture(Boolean.FALSE) : failedFuture(journal.stop(reason));
        });
        // False too when the run goes on after a condition rejecting by throwing, which leaves the step null.
        // Completed here, as a dependent stage would wrap the exception the check fails with
        CompletableFuture<Boolean> holds = new CompletableFuture<>();
        FutureSteps.whenEnded(checked, (value, error) -> {
            if (error != null) {
                holds.completeExceptionally(error);
            } else {
                holds.complete(Boolean.TRUE.equals(value));
            }
        });
        return holds;
    }

    @Override
    public <T extends @Nullable Object, R extends @Nullable Object> CompletableFuture<R> pipeline(
            String name, FuturePipeline<T, R> pipeline, T input) {
        requireName(name, "step");
        requireNonNull(pipeline, "pipeline");
        return FutureSteps.record(journal, name, StepKind.ACTION, record -> pipeline.runWithin(record, input));
    }

    @Override
    public void skip(String name) {
        journal.skip(requireName(name, "step"));
    }

    @Override
    public FutureRun attribute(String key, @Nullable Object value) {
        journal.attribute(key, value);
        return this;
    }

    @Override
    public FutureRun note(String pattern, @Nullable Object... arguments) {
        journal.note(pattern, arguments);
        return this;
    }

}
