package com.chavaillaz.pipeline.summary;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalStateException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.RunReport;

@DisplayName("Recording writer")
class RecordingWriterTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final Pipeline<Integer, Integer> pipeline = Pipeline.<Integer>builder("amounts")
            .options(ticker.options(writer))
            .key(String::valueOf)
            .check("positive", amount -> amount > 0, "amount must be positive")
            .build();

    @Test
    @DisplayName("Keeps the report of each run, in the order they ended")
    void keepsReports() {
        pipeline.evaluate(1);
        pipeline.evaluate(-2);

        assertThat(writer.reports()).extracting(RunReport::key, RunReport::outcome)
                .containsExactly(tuple("1", Outcome.SUCCEEDED), tuple("-2", Outcome.REJECTED));
        assertThatThrownBy(() -> writer.reports().clear()).isInstanceOf(UnsupportedOperationException.class);
    }

    @Test
    @DisplayName("Gives the report of the only run")
    void givesSingle() {
        pipeline.evaluate(1);

        assertThat(writer.single().key()).isEqualTo("1");
    }

    @Test
    @DisplayName("Refuses to give a single report when no run ended, or several did, giving their summaries")
    void refusesSingle() {
        assertThatIllegalStateException().isThrownBy(writer::single)
                .withMessage("Expected the report of one run but found 0");

        pipeline.evaluate(1);
        pipeline.evaluate(-2);

        assertThatIllegalStateException().isThrownBy(writer::single).withMessage("""
                Expected the report of one run but found 2
                  amounts [1] succeeded in <0.1 ms: ✔ positive <0.1 ms
                  amounts [-2] rejected by positive in <0.1 ms: ✘ positive <0.1 ms (amount must be positive)""");
    }

    @Test
    @DisplayName("Forgets the reports kept")
    void clears() {
        pipeline.evaluate(1);

        writer.clear();

        assertThat(writer.reports()).isEmpty();
    }

}
