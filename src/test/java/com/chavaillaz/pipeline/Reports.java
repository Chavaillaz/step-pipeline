package com.chavaillaz.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.List;

import org.assertj.core.groups.Tuple;
import org.jspecify.annotations.Nullable;

/**
 * Reads the reports of runs for the assertions of the tests.
 */
public final class Reports {

    private Reports() {
    }

    /**
     * Gives the name and outcome of each step of a run, to compare with {@code tuple(name, outcome)}.
     *
     * @param report What the run did, such as the report a step carries of the run nested in it
     * @return The name and outcome of each step, in order
     */
    public static List<Tuple> outcomes(@Nullable RunReport report) {
        assertThat(report).isNotNull();
        return report.steps().stream()
                .map(step -> tuple(step.name(), step.outcome()))
                .toList();
    }

    /**
     * Gives the step at a path, failing when the run has none.
     *
     * @param report What the run did
     * @param path   The path of the step, such as {@code validate/amount}
     * @return The step
     */
    public static StepResult step(RunReport report, String path) {
        return report.step(path).orElseThrow(() -> new AssertionError("No step " + path + " in " + report.steps()));
    }

}
