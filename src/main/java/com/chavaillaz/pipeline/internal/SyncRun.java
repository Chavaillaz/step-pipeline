package com.chavaillaz.pipeline.internal;

import static java.util.Objects.requireNonNull;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.PipelineRun;
import com.chavaillaz.pipeline.StepAction;
import com.chavaillaz.pipeline.StepCondition;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepSupplier;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The run a synchronous body records its steps through.
 */
public final class SyncRun implements PipelineRun {

    private final RunJournal journal;

    /**
     * Creates the run of a body.
     *
     * @param journal The journal of the run
     */
    public SyncRun(RunJournal journal) {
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
    public <T extends @Nullable Object, E extends Exception> T step(String name, StepSupplier<T, E> step) throws E {
        requireNonNull(step, "step");
        StepRecord record = begin(name, StepKind.ACTION);
        ObservationScope scope = record.enter();
        try {
            T value = step.get();
            record.succeed();
            return value;
        } catch (Throwable error) {
            record.end(error);
            throw error;
        } finally {
            scope.close();
        }
    }

    @Override
    public <E extends Exception> void step(String name, StepAction<E> step) throws E {
        requireNonNull(step, "step");
        StepRecord record = begin(name, StepKind.ACTION);
        ObservationScope scope = record.enter();
        try {
            step.run();
            record.succeed();
        } catch (Throwable error) {
            record.end(error);
            throw error;
        } finally {
            scope.close();
        }
    }

    @Override
    public <E extends Exception> void rule(String name, StepAction<E> rule) throws E {
        requireNonNull(rule, "rule");
        StepRecord record = begin(name, StepKind.RULE);
        ObservationScope scope = record.enter();
        try {
            rule.run();
            record.succeed();
        } catch (Throwable error) {
            record.end(error);
            if (record.outcome() != StepOutcome.REJECTED || !journal.continuesAfter(record)) {
                throw error;
            }
        } finally {
            scope.close();
        }
    }

    @Override
    public <E extends Exception> boolean check(String name, StepCondition<E> condition, String reason) throws E {
        requireNonNull(condition, "condition");
        requireNonNull(reason, "reason");
        StepRecord record = begin(name, StepKind.RULE);
        boolean holds;
        ObservationScope scope = record.enter();
        try {
            holds = condition.test();
        } catch (Throwable error) {
            record.end(error);
            if (record.outcome() == StepOutcome.REJECTED && journal.continuesAfter(record)) {
                return false;
            }
            throw error;
        } finally {
            scope.close();
        }
        if (holds) {
            record.succeed();
            return true;
        }
        record.reject(reason);
        if (journal.continuesAfter(record)) {
            return false;
        }
        throw journal.stop(reason);
    }

    @Override
    public void skip(String name) {
        journal.skip(RunSettings.requireName(name, "step"));
    }

    @Override
    public PipelineRun attribute(String key, @Nullable Object value) {
        journal.attribute(key, value);
        return this;
    }

    @Override
    public PipelineRun note(String pattern, @Nullable Object... arguments) {
        journal.note(pattern, arguments);
        return this;
    }

    private StepRecord begin(String name, StepKind kind) {
        RunSettings.requireName(name, "step");
        if (!journal.mayStart(kind)) {
            journal.notRun(name);
            throw journal.stop(null);
        }
        return journal.startStep(name, kind);
    }

}
