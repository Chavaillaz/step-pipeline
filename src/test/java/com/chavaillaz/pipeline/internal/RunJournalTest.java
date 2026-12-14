package com.chavaillaz.pipeline.internal;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatExceptionOfType;
import static org.assertj.core.api.Assertions.tuple;

import java.util.List;
import java.util.concurrent.CancellationException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Run journal")
class RunJournalTest {

    final RecordingWriter writer = new RecordingWriter();

    @Test
    @DisplayName("Starts no step once the run ended, such as cancelled from another thread since the step checked it")
    void startsNoStepOnceEnded() {
        PipelineOptions options = PipelineOptions.builder().summaryWriter(writer).build();
        RunJournal journal = new RunSettings<String>("ended", options, RunSettings.defaultLogger("ended"),
                RejectionPolicy.STOP, null, List.of("validate")).start("value");
        journal.cancel();

        assertThatExceptionOfType(CancellationException.class)
                .isThrownBy(() -> journal.startStep("validate", StepKind.ACTION))
                .withMessage("The run ended before the step validate");
        assertThat(outcomes(writer.single())).containsExactly(tuple("validate", NOT_RUN));
    }

}
