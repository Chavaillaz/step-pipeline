package com.chavaillaz.pipeline.internal;

import static java.util.Objects.requireNonNull;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CopyOnWriteArrayList;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.PipelineResult;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepPredicate;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.observer.ObservationScope;
import com.chavaillaz.pipeline.observer.RunObservation;
import com.chavaillaz.pipeline.observer.RunStart;
import com.chavaillaz.pipeline.summary.SummaryWriter;

/**
 * What a run did so far: its steps, the values and remarks it recorded, and whether it was rejected. Completed once,
 * which writes its summary and ends its observation, the first completion winning over any later one. A run nested in
 * a step of another writes no summary: the step reports it. Safe to use from the threads of an asynchronous run.
 */
public final class RunJournal {

    /**
     * The exception by which Mutiny joins several, told by its name as Mutiny is optional.
     */
    private static final String MUTINY_COMPOSITE = "io.smallrye.mutiny.CompositeException";

    private final RunSettings<?> settings;
    private final @Nullable StepRecord parent;
    private final long start;
    private final RunObservation observation;
    private final List<StepRecord> steps = new ArrayList<>();
    private final Map<String, @Nullable Object> attributes = new LinkedHashMap<>();
    private final List<Note> notes = new ArrayList<>();
    private final Set<Throwable> stepErrors = Collections.newSetFromMap(new IdentityHashMap<>());
    // Kept by the outermost run for the runs nested in it: the exceptions their groups carried from other threads
    private final List<Throwable> relayed = new CopyOnWriteArrayList<>();
    private @Nullable String key;
    private boolean rejected;
    private @Nullable PipelineResult<?> result;

    RunJournal(RunSettings<?> settings, @Nullable String key, @Nullable StepRecord parent) {
        this.settings = settings;
        this.key = key;
        this.parent = parent;
        this.start = ticker();
        this.observation = Observers.start(settings.options().observers(), new RunStart(settings.name(), key));
    }

    /**
     * Gives the name of the pipeline.
     *
     * @return The name of the pipeline
     */
    public String pipeline() {
        return settings.name();
    }

    /**
     * Gives what identifies the run.
     *
     * @return The key, or {@code null} when unknown
     */
    public synchronized @Nullable String key() {
        return key;
    }

    /**
     * Sets what identifies the run.
     *
     * @param key The key, converted to text
     */
    public void key(Object key) {
        requireNonNull(key, "key");
        String text = Guard.get("convert the key of a run of " + pipeline(), () -> String.valueOf(key), null);
        if (text != null) {
            synchronized (this) {
                this.key = text;
            }
        }
    }

    PipelineOptions options() {
        return settings.options();
    }

    RunObservation observation() {
        return observation;
    }

    long ticker() {
        return settings.options().ticker().getAsLong();
    }

    /**
     * Gives the time from the start of the run to a reading of its ticker.
     *
     * @param ticks A reading of the ticker
     * @return The time elapsed, zero for a reading taken before the run started
     */
    Duration elapsed(long ticks) {
        return Duration.ofNanos(Math.max(0, ticks - start));
    }

    /**
     * Gives the prefix of the fields this run puts in MDC: the one of the outermost run, for a nested run.
     *
     * @return The prefix
     */
    String fieldPrefix() {
        return root().options().fieldPrefix();
    }

    /**
     * Gives the path of a step of this run: its name, after the path of the step running this run when nested.
     *
     * @param step The name of the step
     * @return The path, such as {@code validate/amount}
     */
    String pathOf(String step) {
        StepRecord outer = parent;
        return outer != null ? outer.path() + "/" + step : step;
    }

    /**
     * Gives the fields a step of this run puts in MDC: its path, the name of the outermost run, and its key, a
     * {@code null} one removing the key of another run. An asynchronous step needs them all, as it runs outside of the
     * scope of its run.
     *
     * @param path The path of the step
     * @return The fields, by name
     */
    Map<String, @Nullable String> stepFields(String path) {
        RunJournal root = root();
        String prefix = root.options().fieldPrefix();
        Map<String, @Nullable String> fields = new LinkedHashMap<>();
        fields.put(prefix + "name", root.pipeline());
        fields.put(prefix + "key", root.key());
        fields.put(prefix + "step", path);
        return fields;
    }

    private RunJournal root() {
        StepRecord outer = parent;
        return outer != null ? outer.journal().root() : this;
    }

    /**
     * Makes the run current on this thread: its observation, and its name and key in MDC, with no step there. A
     * nested run puts the name and key of the outermost run instead, along with the path of the step running it.
     *
     * @return The scope to close on this same thread
     */
    public ObservationScope enter() {
        ObservationScope observed = observation.makeCurrent();
        RunJournal root = root();
        String prefix = fieldPrefix();
        StepRecord outer = parent;
        // Fields left in MDC belong to another run, such as one whose step calls this run without nesting it, or to
        // a step whose subscription a reactive run ends within: none of them may reach the summary
        Map<String, @Nullable String> fields = new LinkedHashMap<>();
        fields.put(prefix + "name", root.pipeline());
        fields.put(prefix + "key", root.key());
        fields.put(prefix + "step", outer != null ? outer.path() : null);
        ObservationScope mdc = Mdc.put(fields);
        return () -> {
            mdc.close();
            observed.close();
        };
    }

    /**
     * Tests the condition of a step within the run, which its calls and its log lines then belong to: an asynchronous
     * run comes to it outside of its scope, on the thread the step before ended on.
     *
     * @param condition The condition
     * @param value     The value the step is given
     * @return Whether the condition holds
     * @throws Exception If the condition cannot be evaluated
     */
    public boolean test(StepPredicate<@Nullable Object> condition, @Nullable Object value) throws Exception {
        ObservationScope scope = enter();
        try {
            return condition.test(value);
        } finally {
            scope.close();
        }
    }

    /**
     * Tells whether the run ended, such as cancelled by its caller while a step was running: a step starting then
     * would be missing from its summary.
     *
     * @return {@code true} once the run is completed
     */
    public synchronized boolean ended() {
        return result != null;
    }

    /**
     * Tells whether a step may start: after a rejection, only a rule does, and only when the pipeline continues
     * after a rejection. Without it, the rejection ends the run before the next step is reached.
     *
     * @param kind What the step does
     * @return {@code false} when the run has to stop before the step
     */
    public synchronized boolean mayStart(StepKind kind) {
        return !rejected || settings.policy() == RejectionPolicy.STOP || kind == StepKind.RULE;
    }

    /**
     * Tells whether the run goes on after a step rejected its input.
     *
     * @param record The step
     * @return {@code true} for a rule when the pipeline continues after a rejection
     */
    public boolean continuesAfter(StepRecord record) {
        return record.kind() == StepKind.RULE && settings.policy() == RejectionPolicy.CONTINUE;
    }

    /**
     * Tells whether the run is nested in a step of another run.
     *
     * @return {@code true} when a step of another run runs it
     */
    public boolean nested() {
        return parent != null;
    }

    /**
     * Records an exception a group carries to the thread of the run from the thread of one of its steps, so that an
     * interruption is not taken for one of the thread of the run.
     *
     * @param error The exception
     */
    public void relay(Throwable error) {
        root().relayed.add(error);
    }

    /**
     * Tells whether a group of this run, or of another run within the same outermost run, carried an exception
     * from the thread of one of its steps.
     *
     * @param error The exception
     * @return {@code true} when the exception comes from another thread
     */
    public boolean relayed(Throwable error) {
        return root().relayed.stream().anyMatch(relayed -> relayed == error);
    }

    /**
     * Gives the exception ending a run whose input was rejected, its rejections being recorded already.
     *
     * @param reason Why the input was rejected, if known
     * @return The exception, without stack trace
     */
    public RuntimeException stop(@Nullable String reason) {
        return new StopSignal(this, reason);
    }

    /**
     * Gives the exception refusing a step once the run ended, such as cancelled with the step it is nested in: the
     * step does not start, the report of the run being built already.
     *
     * @param step The name of the step
     * @return The exception
     */
    public CancellationException endedBefore(String step) {
        return new CancellationException("The run ended before the step " + step);
    }

    /**
     * Starts a step, timed from now.
     *
     * @param name The name of the step
     * @param kind What it does
     * @return The record of the step
     * @throws CancellationException If the run ended, such as cancelled from another thread since the step checked it
     */
    public synchronized StepRecord startStep(String name, StepKind kind) {
        if (result != null) {
            // Under the lock that ends the run, which may have ended since the step checked it
            throw endedBefore(name);
        }
        return startStepAnyway(name, kind);
    }

    /**
     * Starts a step, timed from now, even once the run ended, such as one a reactive body subscribes to compensate
     * its cancellation: the step then runs, missing from the report built already.
     *
     * @param name The name of the step
     * @param kind What it does
     * @return The record of the step
     */
    public synchronized StepRecord startStepAnyway(String name, StepKind kind) {
        StepRecord record = new StepRecord(this, name, kind, steps.size());
        steps.add(record);
        return record;
    }

    /**
     * Records a step that did not run because its condition did not hold.
     *
     * @param name The name of the step
     */
    public synchronized void skip(String name) {
        steps.add(new StepRecord(this, StepResult.of(name, StepOutcome.SKIPPED)));
    }

    /**
     * Records a step that did not run because the run stopped before it.
     *
     * @param name The name of the step
     */
    public synchronized void notRun(String name) {
        steps.add(new StepRecord(this, StepResult.of(name, StepOutcome.NOT_RUN)));
    }

    synchronized void stepEnded(StepResult step) {
        if (step.outcome() == StepOutcome.REJECTED) {
            rejected = true;
        }
        Throwable error = step.error();
        if (error != null) {
            stepErrors.add(error);
        }
    }

    /**
     * Records a value on the step of this run running on this thread, or on the run outside of a step.
     *
     * @param key   The name of the value
     * @param value The value
     */
    public void attribute(String key, @Nullable Object value) {
        requireNonNull(key, "key");
        StepRecord current = CurrentStep.record();
        if (current != null && current.journal() == this) {
            current.attribute(key, value);
        } else {
            synchronized (this) {
                if (result == null) {
                    attributes.put(key, value);
                }
            }
        }
    }

    /**
     * Makes a remark on the step of this run running on this thread, or on the run outside of a step.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders
     */
    public void note(String pattern, @Nullable Object... arguments) {
        requireNonNull(pattern, "pattern");
        StepRecord current = CurrentStep.record();
        if (current != null && current.journal() == this) {
            current.note(pattern, arguments);
        } else {
            synchronized (this) {
                if (result == null) {
                    notes.add(Note.of(pattern, arguments));
                }
            }
        }
    }

    /**
     * Completes the run with the value it produced, rejected when one of its steps rejected the input.
     *
     * @param value The value produced
     * @param <O>   The type of the value
     * @return How the run ended, as first completed
     */
    public <O extends @Nullable Object> PipelineResult<O> completeWith(O value) {
        return finish(value, null, false);
    }

    /**
     * Completes the run with the exception it ended with.
     *
     * @param error The exception
     * @param <O>   The type of the value the run would have produced
     * @return How the run ended, as first completed
     */
    public <O extends @Nullable Object> PipelineResult<O> completeExceptionally(Throwable error) {
        // No value without a successful run: the result built is a rejection or a failure
        return finish(null, requireNonNull(error, "error"), false);
    }

    /**
     * Completes the run as cancelled, the steps still running being cancelled with it.
     */
    public void cancel() {
        finish(null, null, true);
    }

    @SuppressWarnings("unchecked")
    private <O extends @Nullable Object> PipelineResult<O> finish(@Nullable O value, @Nullable Throwable error,
                                                                  boolean cancelled) {
        RunReport report;
        PipelineResult<O> built;
        synchronized (this) {
            if (result != null) {
                return (PipelineResult<O>) result;
            }
            List<StepResult> results = new ArrayList<>(Math.max(steps.size(), settings.plan().size()));
            for (StepRecord record : steps) {
                results.add(record.resultOrCancel());
            }
            List<String> plan = settings.plan();
            for (int i = steps.size(); i < plan.size(); i++) {
                results.add(StepResult.of(plan.get(i), StepOutcome.NOT_RUN));
            }
            report = report(results, error, cancelled);
            built = switch (report.outcome()) {
                // Null when its type admits it, or when the body of a Reactor pipeline completed empty
                case SUCCEEDED -> new PipelineResult.Succeeded<>(Erased.of(value), report);
                case REJECTED -> new PipelineResult.Rejected<>(report);
                case FAILED -> new PipelineResult.Failed<>(requireNonNull(report.error()), report);
                case CANCELLED -> new PipelineResult.Failed<>(new CancellationException("Run cancelled"), report);
            };
            result = built;
        }
        try {
            if (parent == null) {
                write(report);
            }
        } finally {
            // Whatever the summary fails with, even an error the JVM cannot recover from
            observation.end(report);
        }
        return built;
    }

    /**
     * Gives the report of the run, once cancelled if it still runs, such as when the step it is nested in ends first.
     *
     * @return The report
     */
    RunReport reportOrCancel() {
        cancel();
        synchronized (this) {
            return requireNonNull(result).report();
        }
    }

    private RunReport report(List<StepResult> results, @Nullable Throwable error, boolean cancelled) {
        List<StepResult> rejections = results.stream()
                .filter(step -> step.outcome() == StepOutcome.REJECTED)
                .toList();
        Outcome outcome;
        String reason;
        Throwable runError = null;
        if (cancelled) {
            outcome = Outcome.CANCELLED;
            reason = null;
        } else if (error == null) {
            outcome = rejections.isEmpty() ? Outcome.SUCCEEDED : Outcome.REJECTED;
            reason = Results.reasons(rejections, null);
        } else if (error instanceof StopSignal stop) {
            outcome = Outcome.REJECTED;
            reason = Results.reasons(rejections, rejections.isEmpty() ? stop.reason() : null);
        } else if (options().isRejection(error)) {
            // A rejection a step recorded, or one the code threw outside of the steps, which then adds its reason
            outcome = Outcome.REJECTED;
            runError = error;
            reason = Results.reasons(rejections, stepErrors.contains(error) ? null : Results.reasonOf(error));
        } else if (parent == null && !rejections.isEmpty() && wrapsRejection(error, results)) {
            // A nested run fails its step instead, whose exception the outer body may catch to go on
            outcome = Outcome.REJECTED;
            runError = error;
            reason = Results.reasons(rejections, null);
        } else {
            outcome = Outcome.FAILED;
            runError = error;
            reason = Results.describe(error);
        }
        return new RunReport(pipeline(), key, outcome, elapsed(ticker()), results, attributes, notes, reason,
                runError);
    }

    /**
     * Tells whether the exception the run ended with only wraps the rejection of one of its steps. It does more when a
     * step failed with it, or with one of its causes, or when Mutiny joined another exception to the rejection, such
     * as the one of the code failing to handle it.
     */
    private boolean wrapsRejection(Throwable error, List<StepResult> steps) {
        for (Throwable cause : Results.chainOf(error)) {
            if (cause instanceof StopSignal stop && stop.ends(this)) {
                return true;
            }
            for (StepResult step : steps) {
                if (step.error() == cause) {
                    return step.outcome() == StepOutcome.REJECTED;
                }
            }
            // The suppressed exceptions of others are a trace, or the failure to close a resource
            if (cause.getSuppressed().length > 0 && MUTINY_COMPOSITE.equals(cause.getClass().getName())) {
                return false;
            }
        }
        return false;
    }

    private void write(RunReport report) {
        ObservationScope scope = enter();
        try {
            SummaryWriter writer = options().summaryWriter();
            if (writer != null) {
                Guard.run("write the summary of a run of " + pipeline(), () -> writer.write(report));
            } else {
                Guard.run("log the summary of a run of " + pipeline(),
                        () -> SummaryLog.write(report, settings.logger(), options()));
            }
        } finally {
            scope.close();
        }
    }

}
