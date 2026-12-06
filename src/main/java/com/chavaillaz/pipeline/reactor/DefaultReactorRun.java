package com.chavaillaz.pipeline.reactor;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;

/**
 * The run a Reactor body records its steps through.
 */
final class DefaultReactorRun implements ReactorRun {

    private final RunJournal journal;

    DefaultReactorRun(RunJournal journal) {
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
    public <T> Function<Mono<T>, Mono<T>> step(String name) {
        requireName(name, "step");
        return mono -> ReactorSteps.record(journal, name, StepKind.ACTION, record -> mono);
    }

    @Override
    public <T> Function<Mono<T>, Mono<T>> rule(String name) {
        requireName(name, "rule");
        return mono -> ReactorSteps.record(journal, name, StepKind.RULE, record -> mono);
    }

    @Override
    public <T> Mono<T> step(String name, Function<StepContext, ? extends Mono<T>> step) {
        requireName(name, "step");
        return ReactorSteps.record(journal, name, StepKind.ACTION, step::apply);
    }

    @Override
    public <T> Mono<T> rule(String name, Function<StepContext, ? extends Mono<T>> rule) {
        requireName(name, "rule");
        return ReactorSteps.record(journal, name, StepKind.RULE, rule::apply);
    }

    @Override
    public Mono<Boolean> check(String name, StepCondition<?> condition, String reason) {
        requireName(name, "check");
        requireNonNull(condition, "condition");
        requireNonNull(reason, "reason");
        Mono<Boolean> checked = ReactorSteps.record(journal, name, StepKind.RULE, record -> {
            if (condition.test()) {
                return Mono.just(Boolean.TRUE);
            }
            record.reject(reason);
            return record.continuesRun() ? Mono.just(Boolean.FALSE) : Mono.error(journal.stop(reason));
        });
        // A condition rejecting the input by throwing leaves the step empty when the run goes on
        return checked.defaultIfEmpty(Boolean.FALSE);
    }

    @Override
    public <T, R> Mono<R> pipeline(String name, ReactorPipeline<T, R> pipeline, T input) {
        requireName(name, "step");
        requireNonNull(pipeline, "pipeline");
        return ReactorSteps.record(journal, name, StepKind.ACTION, record -> pipeline.runWithin(record, input));
    }

    @Override
    public void skip(String name) {
        journal.skip(requireName(name, "step"));
    }

    @Override
    public ReactorRun attribute(String key, @Nullable Object value) {
        journal.attribute(key, value);
        return this;
    }

    @Override
    public ReactorRun note(String pattern, @Nullable Object... arguments) {
        journal.note(pattern, arguments);
        return this;
    }

}
