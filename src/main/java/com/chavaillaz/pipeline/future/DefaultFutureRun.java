package com.chavaillaz.pipeline.future;

import static java.util.Objects.requireNonNull;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepSupplier;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.RunSettings;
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
        RunSettings.requireName(name, "step");
        requireNonNull(step, "step");
        return FutureSteps.record(journal, name, StepKind.ACTION, record -> step.get());
    }

    @Override
    public <T extends @Nullable Object> CompletableFuture<T> rule(String name,
                                                                  StepSupplier<? extends CompletionStage<T>, ?> rule) {
        RunSettings.requireName(name, "rule");
        requireNonNull(rule, "rule");
        return FutureSteps.record(journal, name, StepKind.RULE, record -> rule.get());
    }

    @Override
    public CompletableFuture<Boolean> check(String name, StepCondition<?> condition, String reason) {
        RunSettings.requireName(name, "check");
        requireNonNull(condition, "condition");
        requireNonNull(reason, "reason");
        CompletableFuture<@Nullable Boolean> checked = FutureSteps.record(journal, name, StepKind.RULE, record -> {
            if (condition.test()) {
                return CompletableFuture.completedFuture(Boolean.TRUE);
            }
            record.reject(reason);
            return record.continuesRun()
                    ? CompletableFuture.completedFuture(Boolean.FALSE)
                    : CompletableFuture.failedFuture(journal.stop(reason));
        });
        return checked.thenApply(Boolean.TRUE::equals);
    }

    @Override
    public <T extends @Nullable Object, R extends @Nullable Object> CompletableFuture<R> pipeline(
            String name, FuturePipeline<T, R> pipeline, T input) {
        RunSettings.requireName(name, "step");
        requireNonNull(pipeline, "pipeline");
        return FutureSteps.record(journal, name, StepKind.ACTION, record -> pipeline.runWithin(record, input));
    }

    @Override
    public void skip(String name) {
        journal.skip(RunSettings.requireName(name, "step"));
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
