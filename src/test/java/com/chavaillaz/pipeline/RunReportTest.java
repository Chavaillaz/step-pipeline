package com.chavaillaz.pipeline;

import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import java.io.IOException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Report of a run")
class RunReportTest {

    final Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
            .check("currency", amount -> true, "unknown currency")
            .check("amount", amount -> amount > 0, "amount must be positive")
            .build();

    final Pipeline<String, Integer> intake = Pipeline.<String>builder("order-intake")
            .map("parse", Integer::parseInt)
            .pipeline("validate", validation)
            .map("persist", amount -> amount + 1)
            .build();

    @Test
    @DisplayName("Tells a step ran, whatever its outcome, unless it was skipped or not run")
    void tellsStepsRan() {
        assertThat(StepOutcome.values()).filteredOn(outcome -> StepResult.of("step", outcome).ran()).containsExactly(
                StepOutcome.SUCCEEDED, StepOutcome.REJECTED, StepOutcome.FAILED, StepOutcome.CANCELLED);
    }

    @Test
    @DisplayName("Finds a step by its name")
    void findsStep() {
        RunReport report = intake.evaluate("4").report();

        assertThat(report.step("persist")).hasValueSatisfying(
                step -> assertThat(step.outcome()).isEqualTo(SUCCEEDED));
    }

    @Test
    @DisplayName("Finds a step of a nested run by its path")
    void findsNestedStep() {
        RunReport report = intake.evaluate("-5").report();

        assertThat(report.step("validate/amount")).hasValueSatisfying(step -> {
            assertThat(step.outcome()).isEqualTo(REJECTED);
            assertThat(step.reason()).isEqualTo("amount must be positive");
        });
    }

    @Test
    @DisplayName("Finds a step whose name holds a slash before the steps of nested runs")
    void findsNameWithSlash() {
        Pipeline<String, Integer> pipeline = Pipeline.<String>builder("slashes")
                .map("parse", Integer::parseInt)
                .pipeline("validate", validation)
                .check("validate/amount", amount -> amount < 100, "amount too high")
                .build();

        RunReport report = pipeline.evaluate("500").report();

        assertThat(report.step("validate/amount")).hasValueSatisfying(
                step -> assertThat(step.reason()).isEqualTo("amount too high"));
        assertThat(report.step("validate/currency")).isPresent();
    }

    @Test
    @DisplayName("Finds nothing at a path no step has")
    void findsNothing() {
        RunReport report = intake.evaluate("4").report();

        assertThat(report.step("missing")).isEmpty();
        assertThat(report.step("validate/missing")).isEmpty();
        assertThat(report.step("parse/amount")).isEmpty();
        assertThat(report.step("validate/")).isEmpty();
        assertThatNullPointerException().isThrownBy(() -> report.step(null)).withMessage("path");
    }

    @Test
    @DisplayName("Gives the paths of the steps deciding a run, into the runs nested in them")
    void givesDecidingPaths() {
        assertThat(intake.evaluate("-5").report().decidingPaths()).containsExactly("validate/amount");
        assertThat(intake.evaluate("4").report().decidingPaths()).isEmpty();
    }

    @Test
    @DisplayName("Gives the path of the step a run failed at when its exception fails to give a cause")
    void givesPathWithoutCause() {
        IllegalStateException thrown = new IllegalStateException("Database down") {
            @Override
            public synchronized Throwable getCause() {
                throw new IllegalStateException("No cause");
            }
        };
        Pipeline<String, String> pipeline = Pipeline.<String>builder("group")
                .parallel(Runnable::run, group -> group
                        .step("save", value -> {
                            throw thrown;
                        })
                        .step("send", value -> {
                            throw new IllegalStateException("Server down");
                        }))
                .build();

        assertThat(pipeline.evaluate("value").report().decidingPaths()).containsExactly("save");
    }

    @Test
    @DisplayName("Gives a failure the path of the step of a nested run it failed at")
    void givesFailedPath() {
        IOException gone = new IOException("disk gone");
        Pipeline<String, String> reading = Pipeline.<String>builder("reading")
                .step("read", input -> {
                    throw gone;
                })
                .build();
        Pipeline<String, String> loading = Pipeline.<String>builder("loading")
                .pipeline("load", reading)
                .build();

        PipelineResult<String> result = loading.evaluate("file");

        assertThat(result).isInstanceOfSatisfying(PipelineResult.Failed.class,
                failed -> assertThat(failed.step()).isEqualTo("load/read"));
    }

}
