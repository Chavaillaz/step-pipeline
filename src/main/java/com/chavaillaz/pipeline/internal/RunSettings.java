package com.chavaillaz.pipeline.internal;

import static java.util.Objects.requireNonNull;

import java.util.List;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectionPolicy;

/**
 * What every run of a pipeline is started with.
 *
 * @param name    The name of the pipeline
 * @param options The settings of the pipeline
 * @param logger  The logger of the summary
 * @param policy  What the pipeline does once a step rejects its input
 * @param key     What identifies a run, read from its input, if given
 * @param plan    The names of the steps declared, in order, none for a body
 * @param <I>     The type of the input
 */
public record RunSettings<I extends @Nullable Object>(
        String name,
        PipelineOptions options,
        Logger logger,
        RejectionPolicy policy,
        @Nullable Function<? super I, ? extends @Nullable Object> key,
        List<String> plan) {

    /**
     * The prefix of the name of the logger of each pipeline, followed by its name.
     */
    public static final String LOGGER_PREFIX = "com.chavaillaz.pipeline.";

    /**
     * Creates the settings, keeping a copy of the plan.
     */
    public RunSettings {
        plan = List.copyOf(plan);
    }

    /**
     * Gives the logger of a pipeline when none is set.
     *
     * @param name The name of the pipeline
     * @return The logger named after the pipeline
     */
    public static Logger defaultLogger(String name) {
        return LoggerFactory.getLogger(LOGGER_PREFIX + name);
    }

    /**
     * Checks the name of a pipeline or of a step.
     *
     * @param name The name
     * @param what What is named, for the message of the exception
     * @return The name
     * @throws IllegalArgumentException If the name is blank
     */
    public static String requireName(String name, String what) {
        if (requireNonNull(name, what).isBlank()) {
            throw new IllegalArgumentException("A " + what + " needs a name");
        }
        return name;
    }

    /**
     * Starts a run.
     *
     * @param input The input of the run, which its key is read from
     * @return The journal of the run
     */
    public RunJournal start(I input) {
        return new RunJournal(this, keyOf(input), null);
    }

    /**
     * Starts a run nested in a step of another run, which reports it in place of a summary.
     *
     * @param step  The step running it
     * @param input The input of the run, which its key is read from
     * @return The journal of the run
     */
    public RunJournal startWithin(StepRecord step, I input) {
        RunJournal journal = new RunJournal(this, keyOf(input), step);
        step.nest(journal);
        return journal;
    }

    private @Nullable String keyOf(I input) {
        Function<? super I, ? extends @Nullable Object> function = key;
        if (function == null) {
            return null;
        }
        try {
            Object value = function.apply(input);
            return value != null ? String.valueOf(value) : null;
        } catch (Throwable error) {
            Guard.warn("read the key of a run of " + name, error);
            return null;
        }
    }

}
