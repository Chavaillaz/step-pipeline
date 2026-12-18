package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.internal.RunSettings.requireName;
import static java.util.Objects.requireNonNull;

import java.io.Serial;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.internal.Results;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepKind;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The run a synchronous body records its steps through.
 */
final class DefaultPipelineRun implements PipelineRun {

    private final RunJournal journal;

    DefaultPipelineRun(RunJournal journal) {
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
            record.end(stepError(error));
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
            record.end(stepError(error));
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
            record.end(stepError(error));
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
            record.end(stepError(error));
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
    public <T extends @Nullable Object, R extends @Nullable Object> R pipeline(String name, Pipeline<T, R> pipeline,
                                                                             T input) {
        requireNonNull(pipeline, "pipeline");
        StepRecord record = begin(name, StepKind.ACTION);
        PipelineResult<R> result;
        ObservationScope scope = record.enter();
        try {
            result = pipeline.evaluateWithin(record, input);
        } catch (Throwable error) {
            // Such as an error the JVM cannot recover from, which the nested run rethrows
            record.end(error);
            throw error;
        } finally {
            scope.close();
        }
        return switch (result) {
            case PipelineResult.Succeeded<R> succeeded -> {
                record.succeed();
                yield succeeded.value();
            }
            case PipelineResult.Rejected<R> rejected -> throw record.rejectedBy(rejected);
            case PipelineResult.Failed<R> failed -> {
                record.end(failed.error());
                throw failed.error() instanceof Exception error && !(error instanceof RuntimeException)
                        ? new NestedFailure(failed)
                        : Results.unchecked(failed);
            }
        };
    }

    @Override
    public void skip(String name) {
        journal.skip(requireName(name, "step"));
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
        requireName(name, "step");
        if (journal.ended()) {
            // Cancelled with the step it is nested in, such as at its deadline: the body starts no other step
            throw journal.endedBefore(name);
        }
        if (!journal.mayStart(kind)) {
            journal.notRun(name);
            throw journal.stop(null);
        }
        return journal.startStep(name, kind);
    }

    /**
     * Gives the exception a step ended with: the one it threw, or for a nested run it called, the checked exception
     * the run failed with rather than the {@link NestedFailure} carrying it out of the body.
     *
     * @param error The exception the step threw
     * @return The exception to record
     */
    private static Throwable stepError(Throwable error) {
        return error instanceof NestedFailure nested ? requireNonNull(nested.getCause()) : error;
    }

    /**
     * The checked exception a nested run failed with, which a body cannot throw as it is: unless the body handles it,
     * the run of the body takes it back, and fails with it as its step did.
     */
    static final class NestedFailure extends PipelineException {

        @Serial
        private static final long serialVersionUID = 1L;

        private NestedFailure(PipelineResult.Failed<?> failed) {
            super(Results.message(failed.report()), failed.error(), failed.report());
        }

    }

}
