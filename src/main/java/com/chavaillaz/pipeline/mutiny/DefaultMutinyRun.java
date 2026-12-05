package com.chavaillaz.pipeline.mutiny;

import static java.util.Objects.requireNonNull;

import java.util.function.Function;

import io.smallrye.mutiny.Uni;
import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.RunSettings;
import com.chavaillaz.pipeline.internal.StepKind;

/**
 * The run a Mutiny body records its steps through.
 */
final class DefaultMutinyRun implements MutinyRun {

    private final RunJournal journal;

    DefaultMutinyRun(RunJournal journal) {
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
    public <T extends @Nullable Object> Function<Uni<T>, Uni<T>> step(String name) {
        RunSettings.requireName(name, "step");
        return uni -> MutinySteps.record(journal, name, StepKind.ACTION, record -> uni);
    }

    @Override
    public <T extends @Nullable Object> Function<Uni<T>, Uni<T>> rule(String name) {
        RunSettings.requireName(name, "rule");
        return uni -> MutinySteps.record(journal, name, StepKind.RULE, record -> uni);
    }

    @Override
    public <T extends @Nullable Object> Uni<T> step(String name, Function<StepContext, Uni<T>> step) {
        RunSettings.requireName(name, "step");
        return MutinySteps.record(journal, name, StepKind.ACTION, step::apply);
    }

    @Override
    public <T extends @Nullable Object> Uni<T> rule(String name, Function<StepContext, Uni<T>> rule) {
        RunSettings.requireName(name, "rule");
        return MutinySteps.record(journal, name, StepKind.RULE, rule::apply);
    }

    @Override
    public Uni<Boolean> check(String name, StepCondition<?> condition, String reason) {
        RunSettings.requireName(name, "check");
        requireNonNull(condition, "condition");
        requireNonNull(reason, "reason");
        Uni<@Nullable Boolean> checked = MutinySteps.record(journal, name, StepKind.RULE, record -> {
            if (condition.test()) {
                return Uni.createFrom().item(Boolean.TRUE);
            }
            record.reject(reason);
            return record.continuesRun()
                    ? Uni.createFrom().item(Boolean.FALSE)
                    : Uni.createFrom().failure(journal.stop(reason));
        });
        return checked.onItem().transform(Boolean.TRUE::equals);
    }

    @Override
    public <T extends @Nullable Object, R extends @Nullable Object> Uni<R> pipeline(
            String name, MutinyPipeline<T, R> pipeline, T input) {
        RunSettings.requireName(name, "step");
        requireNonNull(pipeline, "pipeline");
        return MutinySteps.record(journal, name, StepKind.ACTION, record -> pipeline.runWithin(record, input));
    }

    @Override
    public void skip(String name) {
        journal.skip(RunSettings.requireName(name, "step"));
    }

    @Override
    public MutinyRun attribute(String key, @Nullable Object value) {
        journal.attribute(key, value);
        return this;
    }

    @Override
    public MutinyRun note(String pattern, @Nullable Object... arguments) {
        journal.note(pattern, arguments);
        return this;
    }

}
