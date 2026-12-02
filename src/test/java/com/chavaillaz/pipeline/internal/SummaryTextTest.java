package com.chavaillaz.pipeline.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;

@DisplayName("Summary text")
class SummaryTextTest {

    static StepResult step(String name, StepOutcome outcome, long millis) {
        return new StepResult(name, outcome, Duration.ofMillis(millis), null, null, Map.of(), List.of());
    }

    @Test
    @DisplayName("Names the step running when a run was cancelled")
    void cancelled() {
        RunReport report = new RunReport("stream", "K", Outcome.CANCELLED, Duration.ofMillis(12),
                List.of(step("fetch", StepOutcome.SUCCEEDED, 2), step("wait", StepOutcome.CANCELLED, 10),
                        StepResult.of("send", StepOutcome.NOT_RUN)),
                Map.of(), List.of(), null, null);

        assertThat(SummaryText.render(report, PipelineOptions.defaults()))
                .isEqualTo("stream [K] cancelled at wait in 12 ms: ✔ fetch 2.0 ms, ⊘ wait 10 ms, · send");
    }

    @Test
    @DisplayName("Writes a run without steps on its line alone")
    void withoutSteps() {
        RunReport report = new RunReport("empty", null, Outcome.SUCCEEDED, Duration.ofMillis(1),
                List.of(), Map.of(), List.of(), null, null);

        assertThat(SummaryText.render(report, PipelineOptions.defaults())).isEqualTo("empty succeeded in 1.0 ms");
    }

    @Test
    @DisplayName("Writes a note whose arguments cannot be written as SLF4J does")
    void writesFailingNote() {
        Object failing = new Object() {
            @Override
            public String toString() {
                throw new IllegalStateException("No text");
            }
        };
        RunReport report = new RunReport("noted", null, Outcome.REJECTED, Duration.ZERO, List.of(),
                Map.of(), List.of(Note.of("value {}", failing)), "refused", null);

        assertThat(SummaryText.render(report, PipelineOptions.defaults()))
                .startsWith("noted rejected in <0.1 ms (refused; value ")
                .contains("FAILED toString()");
    }

    @Test
    @DisplayName("Keeps a character whole when cutting a value short")
    void keepsCharacters() {
        PipelineOptions options = PipelineOptions.builder().maxValueLength(2).build();

        assertThat(SummaryText.truncate("a😀b", options)).isEqualTo("a...");
        assertThat(SummaryText.truncate("ab", options)).isEqualTo("ab");
    }

}
