package com.chavaillaz.pipeline;

import java.util.List;

import org.jspecify.annotations.Nullable;

import com.chavaillaz.pipeline.internal.Results;

/**
 * How a run ended, for the code deciding what to do with its input:
 * <pre>{@code
 * switch (pipeline.evaluate(message)) {
 *     case Succeeded<Order> succeeded -> acknowledge(succeeded.value());
 *     case Rejected<Order> rejected -> deadLetter(message, rejected.reason());
 *     case Failed<Order> failed -> retryLater(message, failed.error());
 * }
 * }</pre>
 * A cancelled run has no result, as nobody waits for it any longer, but its summary is written.
 *
 * @param <O> The type of the value the pipeline produces
 */
public sealed interface PipelineResult<O extends @Nullable Object>
        permits PipelineResult.Succeeded, PipelineResult.Rejected, PipelineResult.Failed {

    /**
     * Gives what the run did.
     *
     * @return The report of the run
     */
    RunReport report();

    /**
     * Gives how the run ended.
     *
     * @return The outcome of the run
     */
    default Outcome outcome() {
        return report().outcome();
    }

    /**
     * Gives the value of a successful run, or throws how the run ended otherwise: the exception a step was rejected
     * with or failed with, unchanged unless checked, which a {@link RejectedException} or a
     * {@link PipelineException} then carries as its cause, and a {@link RejectedException} describing the run for a
     * check that did not hold, or for a {@link RejectedException} a step threw, which it then carries as its cause.
     *
     * @return The value the run produced
     */
    O orElseThrow();

    /**
     * A run whose steps succeeded.
     *
     * @param value  The value it produced
     * @param report What it did
     * @param <O>    The type of the value
     */
    record Succeeded<O extends @Nullable Object>(O value, RunReport report) implements PipelineResult<O> {

        @Override
        public O orElseThrow() {
            return value;
        }

    }

    /**
     * A run whose input a step refused.
     *
     * @param report What it did
     * @param <O>    The type of the value it would have produced
     */
    record Rejected<O extends @Nullable Object>(RunReport report) implements PipelineResult<O> {

        /**
         * Gives why the input was refused.
         *
         * @return The reasons of the rejections, separated by semicolons
         */
        public String reason() {
            String reason = report.reason();
            return reason != null ? reason : "rejected";
        }

        /**
         * Gives the steps that refused the input.
         *
         * @return The rejected steps, more than one when the pipeline continues after a rejection
         */
        public List<StepResult> rejections() {
            return report.rejections();
        }

        @Override
        public O orElseThrow() {
            throw Results.unchecked(this);
        }

    }

    /**
     * A run that ended with an unexpected exception.
     *
     * @param error  The exception it ended with
     * @param report What it did
     * @param <O>    The type of the value it would have produced
     */
    record Failed<O extends @Nullable Object>(Throwable error, RunReport report) implements PipelineResult<O> {

        /**
         * Gives the step the run failed at, by its path: {@code validate/read} for a step of a nested run.
         *
         * @return The path of the step, or {@code null} when the run failed outside of its steps
         */
        public @Nullable String step() {
            List<String> deciding = report.decidingPaths();
            return deciding.isEmpty() ? null : deciding.getFirst();
        }

        @Override
        public O orElseThrow() {
            throw Results.unchecked(this);
        }

    }

}
