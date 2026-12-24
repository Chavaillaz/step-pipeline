package com.chavaillaz.pipeline;

import static java.util.Objects.requireNonNull;
import static java.util.concurrent.CompletableFuture.completedFuture;
import static java.util.concurrent.TimeUnit.NANOSECONDS;

import java.io.Serial;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.TimeoutException;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.Pipeline.SyncStep;
import com.chavaillaz.pipeline.internal.Durations;
import com.chavaillaz.pipeline.internal.Guard;
import com.chavaillaz.pipeline.internal.Handoff;
import com.chavaillaz.pipeline.internal.RunJournal;
import com.chavaillaz.pipeline.internal.StepRecord;
import com.chavaillaz.pipeline.observer.ObservationScope;

/**
 * The steps a call to {@link Pipeline.Builder#parallel(Executor, java.util.function.UnaryOperator)} declared, marked
 * with the same group: two calls give two groups, run one after the other, even on the same executor.
 */
final class ParallelGroup {

    private final Executor executor;
    private final @Nullable Duration timeout;
    private final long timeoutNanos;

    /**
     * Creates a group.
     *
     * @param executor The executor running its steps
     * @param timeout  How long its steps may take once their conditions are tested, if limited
     */
    ParallelGroup(Executor executor, @Nullable Duration timeout) {
        this.executor = executor;
        this.timeout = timeout;
        this.timeoutNanos = timeout != null ? saturatedNanos(timeout) : Long.MAX_VALUE;
    }

    /**
     * Runs the steps of the group at once, then ends the run as the first of them ending it would: the first
     * failure in their order, otherwise the first rejection the run does not go on after.
     *
     * @param members The steps of the group
     * @param value   The value they are given
     * @param journal The journal of the run
     * @throws Exception The exception ending the run, if any
     */
    void execute(List<SyncStep> members, @Nullable Object value, RunJournal journal) throws Exception {
        Handoff handoff = Handoff.capture();
        List<Tested> tested = test(members, value, journal);
        long begin = System.nanoTime();
        List<Started> started = new ArrayList<>();
        try {
            for (int i = 0; i < tested.size(); i++) {
                Started start = start(members.get(i), tested.get(i), value, journal, handoff, begin);
                if (start != null) {
                    started.add(start);
                }
            }
        } catch (InterruptedException | CancellationException stopped) {
            // A condition interrupted on the thread of the run, or the run cancelled while the steps start: the group
            // stops as it would while waiting for them
            cancel(started);
            throw stopped;
        }
        List<@Nullable Throwable> errors = await(started, begin);
        Throwable failure = null;
        Throwable rejection = null;
        for (int i = 0; i < started.size(); i++) {
            Throwable error = errors.get(i);
            if (error == null) {
                continue;
            }
            // The JVM cannot go on after such an error, whatever the failures of the steps before it
            Guard.rethrowFatal(error);
            StepRecord record = started.get(i).record();
            if (record.outcome() != StepOutcome.REJECTED) {
                failure = failure != null ? failure : error;
            } else if (!record.continuesRun()) {
                rejection = rejection != null ? rejection : error;
            }
        }
        Throwable ending = failure != null ? failure : rejection;
        if (ending != null) {
            journal.relay(ending);
            throw new Relayed(ending);
        }
        if (tested.stream().anyMatch(step -> step.outcome() == StepOutcome.NOT_RUN)) {
            // The rejection recorded before the group ends the run after it, as it would before such a step
            throw journal.stop(null);
        }
    }

    /**
     * Tests the conditions of the steps on the thread of the run, before any of them starts: the steps of a group do
     * not see the outcomes of each other, nor do their conditions, whose time the deadline leaves out.
     *
     * @return What becomes of each step, up to the one whose condition is interrupted, if any: none starts then
     * @throws CancellationException If the run ended while a condition ran
     */
    private static List<Tested> test(List<SyncStep> members, @Nullable Object value, RunJournal journal) {
        List<Tested> tested = new ArrayList<>(members.size());
        for (SyncStep member : members) {
            if (journal.ended()) {
                // Cancelled while a condition ran, such as with the step the run is nested in
                throw journal.endedBefore(member.name());
            }
            Tested step = journal.mayStart(member.kind())
                    ? test(member.condition(), value)
                    : new Tested(StepOutcome.NOT_RUN, null);
            tested.add(step);
            if (step.error() instanceof InterruptedException) {
                tested.replaceAll(before -> before.starts() ? new Tested(StepOutcome.NOT_RUN, null) : before);
                return tested;
            }
        }
        return tested;
    }

    private static Tested test(@Nullable StepPredicate<Object> condition, @Nullable Object value) {
        try {
            boolean applies = condition == null || condition.test(value);
            return new Tested(applies ? null : StepOutcome.SKIPPED, null);
        } catch (Throwable error) {
            return new Tested(null, error);
        }
    }

    /**
     * Starts a step of the group on the executor, or records why it does not run.
     *
     * @return The step started, or {@code null} when it does not run
     * @throws InterruptedException  If its condition was interrupted, on the thread of the run
     * @throws CancellationException If the run ended before the step started
     */
    private @Nullable Started start(SyncStep member, Tested tested, @Nullable Object value, RunJournal journal,
                                    Handoff handoff, long begin) throws InterruptedException {
        if (tested.outcome() == StepOutcome.NOT_RUN) {
            journal.notRun(member.name());
            return null;
        }
        if (tested.outcome() == StepOutcome.SKIPPED) {
            journal.skip(member.name());
            return null;
        }
        StepRecord record = journal.startStep(member.name(), member.kind());
        Throwable error = tested.error();
        if (error != null) {
            record.end(error);
            if (error instanceof InterruptedException interrupted) {
                throw interrupted;
            }
            return new Started(record, completedFuture(error));
        }
        FutureTask<@Nullable Throwable> task = new FutureTask<>(() -> run(member, value, journal, record, handoff, begin));
        try {
            executor.execute(task);
        } catch (Throwable refused) {
            // Such as an executor shut down: the step fails, the others running still
            record.end(refused);
            return new Started(record, completedFuture(refused));
        }
        return new Started(record, task);
    }

    /**
     * Runs a step of the group on a thread of the executor, unless it ended while it waited for one, or the deadline
     * of the group passed meanwhile.
     *
     * @return The exception the step ended with, {@code null} when it succeeded
     */
    private @Nullable Throwable run(SyncStep member, @Nullable Object value, RunJournal journal, StepRecord record,
                                    Handoff handoff, long begin) {
        if (System.nanoTime() - begin >= timeoutNanos) {
            // Too late to start: the step fails as at the deadline, unless the thread of the run failed it already
            TimeoutException expired = expired(record);
            record.end(expired);
            return expired;
        }
        if (record.outcome() != null) {
            // Cancelled before a thread took it, its future not cancelled yet: the step does not start
            return new CancellationException("The step " + record.name() + " ended before it started");
        }
        ObservationScope scope = handoff.enter(record);
        try {
            member.action().apply(value, record);
            record.succeed();
            return null;
        } catch (Throwable error) {
            // A check that did not hold ended its step already: the stop it throws leaves it as it is
            record.end(error);
            if (error instanceof InterruptedException && !journal.relayed(error)) {
                // Kept for the executor this thread belongs to, rather than given to the thread of the run, unless the
                // group of a run nested in the step carried it from another thread
                Thread.currentThread().interrupt();
            }
            return error;
        } finally {
            scope.close();
        }
    }

    /**
     * Waits for the steps started to end, cancelling those still running when this thread is interrupted.
     *
     * @param started The steps started
     * @param begin   When the steps started, as {@link System#nanoTime()} gave it
     * @return The exception each step ended with, {@code null} for those that succeeded
     * @throws InterruptedException If this thread is interrupted while it waits
     */
    private List<@Nullable Throwable> await(List<Started> started, long begin) throws InterruptedException {
        List<@Nullable Throwable> errors = new ArrayList<>(started.size());
        try {
            for (Started step : started) {
                errors.add(await(step, begin));
            }
        } catch (InterruptedException interrupted) {
            cancel(started);
            throw interrupted;
        }
        return errors;
    }

    /**
     * Cancels the steps started, every one before any is interrupted: a step the interruption stops then fails
     * nothing, and the thread it frees starts none of those still waiting.
     *
     * @param started The steps started
     */
    private static void cancel(List<Started> started) {
        for (Started step : started) {
            step.record().cancel();
        }
        for (Started step : started) {
            step.ending().cancel(true);
        }
    }

    /**
     * Waits for a step to end, failing it once the deadline of the group passed.
     *
     * @return The exception the step ended with, {@code null} when it succeeded
     */
    private @Nullable Throwable await(Started step, long begin) throws InterruptedException {
        Future<@Nullable Throwable> ending = step.ending();
        try {
            if (timeout != null) {
                try {
                    return ending.get(Math.max(0, timeoutNanos - (System.nanoTime() - begin)), NANOSECONDS);
                } catch (TimeoutException late) {
                    TimeoutException expired = expired(step.record());
                    if (step.record().end(expired)) {
                        // Interrupted, or kept from starting: an end of its own comes after the one of the deadline
                        ending.cancel(true);
                        return expired;
                    }
                    // Ended as the deadline passed: its own end stands, which its thread is about to give
                }
            }
            return ending.get();
        } catch (ExecutionException thrown) {
            // Thrown out of the step rather than returned, such as an error of an observer the JVM cannot recover from
            Throwable error = thrown.getCause();
            step.record().end(error);
            return error;
        } catch (CancellationException cancelled) {
            // Such as by an executor cancelling the tasks it holds once shut down
            step.record().cancel();
            return cancelled;
        }
    }

    private TimeoutException expired(StepRecord record) {
        return new TimeoutException("The step " + record.name() + " did not end within "
                + Durations.format(requireNonNull(timeout)));
    }

    private static long saturatedNanos(Duration duration) {
        try {
            return duration.toNanos();
        } catch (ArithmeticException tooLong) {
            return Long.MAX_VALUE;
        }
    }

    /**
     * What becomes of a step of a group once its condition is tested.
     *
     * @param outcome Why the step does not run, if it does not
     * @param error   The exception its condition threw, if any
     */
    private record Tested(@Nullable StepOutcome outcome, @Nullable Throwable error) {

        boolean starts() {
            return outcome == null && error == null;
        }

    }

    /**
     * A step of a group once started: its record, and the future of the exception it ends with, {@code null} when it
     * succeeds.
     */
    private record Started(StepRecord record, Future<@Nullable Throwable> ending) {
    }

    /**
     * Carries the exception a step of a group ends the run with to the thread of the run, which does not take the
     * interruption of the thread of the step for its own.
     */
    static final class Relayed extends RuntimeException {

        @Serial
        private static final long serialVersionUID = 1L;

        private Relayed(Throwable error) {
            super(null, error, false, false);
        }

        Throwable error() {
            return requireNonNull(getCause());
        }

    }

}
