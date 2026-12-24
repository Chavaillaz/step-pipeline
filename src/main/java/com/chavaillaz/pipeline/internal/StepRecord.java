package com.chavaillaz.pipeline.internal;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.StepObservation;
import com.chavaillaz.pipeline.observer.StepStart;

/**
 * A step of a run, timed from its start, and ended once: the first outcome given wins over any later one, such as
 * the cancellation of a step that already completed.
 */
public final class StepRecord implements StepContext {

    private final RunJournal journal;
    private final String name;
    private final String path;
    private final StepKind kind;
    private final long start;
    private final StepObservation observation;
    private final Map<String, @Nullable Object> attributes = new LinkedHashMap<>();
    private final List<Note> notes = new ArrayList<>();
    private volatile @Nullable RunJournal nested;
    private volatile @Nullable StepResult result;

    StepRecord(RunJournal journal, String name, StepKind kind, int index) {
        this.journal = journal;
        this.name = name;
        this.path = journal.pathOf(name);
        this.kind = kind;
        this.start = journal.ticker();
        this.observation = journal.observation().startStep(new StepStart(journal.pipeline(), name, index));
    }

    StepRecord(RunJournal journal, StepResult finished) {
        this.journal = journal;
        this.name = finished.name();
        this.path = journal.pathOf(name);
        this.kind = StepKind.ACTION;
        this.start = 0;
        this.observation = Observers.noopStep();
        this.result = finished;
    }

    RunJournal journal() {
        return journal;
    }

    @Override
    public String name() {
        return name;
    }

    /**
     * Gives the name of the step after the path of the step running its run, when nested.
     *
     * @return The path, such as {@code validate/amount}
     */
    String path() {
        return path;
    }

    /**
     * Nests a run in the step, which reports it once ended: nested in a step that ended already, the run is cancelled.
     *
     * @param run The journal of the nested run
     */
    void nest(RunJournal run) {
        nested = run;
        if (result != null) {
            run.cancel();
        }
    }

    /**
     * Gives what the step does.
     *
     * @return The kind of the step
     */
    public StepKind kind() {
        return kind;
    }

    /**
     * Gives how the step ended.
     *
     * @return The outcome, or {@code null} while it runs
     */
    public @Nullable StepOutcome outcome() {
        StepResult ended = result;
        return ended != null ? ended.outcome() : null;
    }

    @Override
    public StepRecord attribute(String key, @Nullable Object value) {
        requireNonNull(key, "key");
        synchronized (this) {
            if (result == null) {
                attributes.put(key, value);
            }
        }
        return this;
    }

    @Override
    public StepRecord note(String pattern, @Nullable Object... arguments) {
        requireNonNull(pattern, "pattern");
        synchronized (this) {
            if (result == null) {
                notes.add(Note.of(pattern, arguments));
            }
        }
        return this;
    }

    /**
     * Makes the step the one running on this thread: for {@link StepContext#current()}, for its observation, and as
     * a field in MDC, with its path when nested, along with the name of the outermost run and the key a body may have
     * set since its run started.
     *
     * @return The scope to close on this same thread
     */
    public Scope enter() {
        return new Scope();
    }

    /**
     * Gives the entries a Reactor pipeline writes into the context the step subscribes with.
     *
     * @return The entries of the observers of the step
     */
    public Map<Object, Object> contextEntries() {
        return observation.contextEntries();
    }

    /**
     * Ends the step as succeeded, unless it ended already.
     */
    public void succeed() {
        finish(StepOutcome.SUCCEEDED, null, null);
    }

    /**
     * Ends the step as rejected by a check that did not hold.
     *
     * @param reason Why the input is refused
     */
    public void reject(String reason) {
        finish(StepOutcome.REJECTED, reason, null);
    }

    /**
     * Ends the step with the exception it threw: rejected when the exception rejects the input, failed otherwise.
     *
     * @param error The exception
     * @return {@code true} when this call ended the step, {@code false} when it had ended already
     */
    public boolean end(Throwable error) {
        if (journal.options().isRejection(error)) {
            return finish(StepOutcome.REJECTED, Results.reasonOf(error), error);
        }
        return finish(StepOutcome.FAILED, Results.describe(error), error);
    }

    /**
     * Ends the step as cancelled, unless it ended already.
     */
    public void cancel() {
        finish(StepOutcome.CANCELLED, null, null);
    }

    /**
     * Ends the step as rejected by the run nested in it, with its reasons and the exception it was rejected with,
     * whatever the options of this run make of that exception.
     *
     * @param rejection How the nested run ended
     * @return The exception stopping this run, with the reasons of the nested run
     */
    public RuntimeException rejectedBy(PipelineResult.Rejected<?> rejection) {
        finish(StepOutcome.REJECTED, rejection.reason(), Results.rejectionError(rejection.report()));
        return journal.stop(rejection.reason());
    }

    /**
     * Tells whether the run goes on once this step rejected its input.
     *
     * @return {@code true} for a rule when the pipeline continues after a rejection
     */
    public boolean continuesRun() {
        return journal.continuesAfter(this);
    }

    /**
     * Gives the exception ending the run once this step rejected its input.
     *
     * @return The exception, without stack trace
     */
    public RuntimeException stopRun() {
        return journal.stop(null);
    }

    StepResult resultOrCancel() {
        if (result == null) {
            cancel();
        }
        return requireNonNull(result);
    }

    private boolean finish(StepOutcome outcome, @Nullable String reason, @Nullable Throwable error) {
        RunJournal run = nested;
        // The run nested in the step ends before it, cancelled if still running, so that the step reports it whole
        RunReport report = run != null ? run.reportOrCancel() : null;
        StepResult ended;
        synchronized (this) {
            if (result != null) {
                return false;
            }
            Duration duration = Duration.ofNanos(Math.max(0, journal.ticker() - start));
            ended = new StepResult(name, outcome, journal.elapsed(start), duration, reason, error, attributes, notes,
                    report);
            result = ended;
        }
        RunJournal late = nested;
        if (late != run && late != null) {
            // A run nested while the step ended is missing from its report, and ends with it all the same
            late.cancel();
        }
        // Outside of the lock of the step: the journal takes its own, held while it cancels the steps still running
        journal.stepEnded(ended);
        observation.end(ended);
        return true;
    }

    /**
     * Makes the step the one running on a thread, until closed on that same thread.
     */
    public final class Scope implements ObservationScope {

        private final @Nullable StepRecord before;
        private final ObservationScope current;
        private final ObservationScope observed;
        private final Mdc.Entries mdc;

        private Scope() {
            before = CurrentStep.record();
            current = CurrentStep.enter(StepRecord.this);
            observed = observation.makeCurrent();
            mdc = Mdc.put(journal.stepFields(path));
        }

        @Override
        public void close() {
            mdc.close();
            observed.close();
            current.close();
        }

        /**
         * Leaves the step for a while, giving back to what runs outside of it what was current before.
         *
         * @return The scope to close on this same thread to go back to the step
         */
        ObservationScope outside() {
            ObservationScope fields = mdc.outside();
            ObservationScope observations = Observers.outside(observed);
            ObservationScope running = CurrentStep.enter(before);
            return () -> {
                running.close();
                observations.close();
                fields.close();
            };
        }

    }

}
