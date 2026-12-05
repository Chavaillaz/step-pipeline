package com.chavaillaz.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.event.Level;

import com.chavaillaz.pipeline.observer.PipelineObserver;
import com.chavaillaz.pipeline.summary.SummaryFormat;
import com.chavaillaz.pipeline.summary.SummaryWriter;
import com.chavaillaz.pipeline.summary.Symbols;

@DisplayName("Pipeline options")
class PipelineOptionsTest {

    @Test
    @DisplayName("Defaults to a summary on one line, logged at a level following the outcome, without observer")
    void defaults() {
        PipelineOptions options = PipelineOptions.defaults();

        assertThat(options.format()).isEqualTo(SummaryFormat.LINE);
        assertThat(options.level(Outcome.SUCCEEDED)).isEqualTo(Level.INFO);
        assertThat(options.level(Outcome.REJECTED)).isEqualTo(Level.WARN);
        assertThat(options.level(Outcome.FAILED)).isEqualTo(Level.ERROR);
        assertThat(options.level(Outcome.CANCELLED)).isEqualTo(Level.WARN);
        assertThat(options.symbols()).isEqualTo(Symbols.UNICODE);
        assertThat(options.collapseSteps()).isFalse();
        assertThat(options.fieldPrefix()).isEqualTo("pipeline.");
        assertThat(options.maxValueLength()).isEqualTo(256);
        assertThat(options.summaryWriter()).isNull();
        assertThat(options.observers()).isEmpty();
        assertThat(options.rejectOn()).isEmpty();
        assertThat(options.ticker().getAsLong()).isPositive();
    }

    @Test
    @DisplayName("Copies every setting into the builder it starts")
    void copiesSettings() {
        SummaryWriter writer = report -> {
        };
        PipelineObserver observer = run -> {
            throw new UnsupportedOperationException();
        };
        PipelineOptions options = PipelineOptions.builder()
                .format(SummaryFormat.TABLE)
                .level(Outcome.SUCCEEDED, Level.DEBUG)
                .symbols(Symbols.ASCII)
                .collapseSteps(true)
                .fieldPrefix("p_")
                .maxValueLength(12)
                .summaryWriter(writer)
                .observer(observer)
                .rejectOn(IllegalArgumentException.class)
                .ticker(() -> 7)
                .build();

        PipelineOptions copy = options.toBuilder().build();

        assertThat(copy.format()).isEqualTo(SummaryFormat.TABLE);
        assertThat(copy.level(Outcome.SUCCEEDED)).isEqualTo(Level.DEBUG);
        assertThat(copy.symbols()).isEqualTo(Symbols.ASCII);
        assertThat(copy.collapseSteps()).isTrue();
        assertThat(copy.fieldPrefix()).isEqualTo("p_");
        assertThat(copy.maxValueLength()).isEqualTo(12);
        assertThat(copy.summaryWriter()).isSameAs(writer);
        assertThat(copy.observers()).containsExactly(observer);
        assertThat(copy.rejectOn()).containsExactly(IllegalArgumentException.class);
        assertThat(copy.ticker().getAsLong()).isEqualTo(7);
    }

    @Test
    @DisplayName("Tells a rejection from a failure by the type of the exception")
    void tellsRejections() {
        PipelineOptions options = PipelineOptions.builder().rejectOn(IllegalArgumentException.class).build();

        assertThat(options.isRejection(new RejectedException("refused"))).isTrue();
        assertThat(options.isRejection(new NumberFormatException("subtype"))).isTrue();
        assertThat(options.isRejection(new IllegalStateException("failure"))).isFalse();
    }

    @Test
    @DisplayName("Refuses a length kept that is not positive")
    void refusesLength() {
        assertThatIllegalArgumentException().isThrownBy(() -> PipelineOptions.builder().maxValueLength(0));
    }

    @Test
    @DisplayName("Gives each outcome of a step its symbol")
    void givesSymbols() {
        assertThat(StepOutcome.values()).extracting(Symbols.UNICODE::of)
                .containsExactly("✔", "✘", "⚠", "○", "·", "⊘");
        assertThat(StepOutcome.values()).extracting(Symbols.ASCII::of)
                .containsExactly("+", "x", "!", "-", ".", "/");
    }

    @Test
    @DisplayName("Refuses a missing symbol, rather than failing each summary showing it")
    void refusesMissingSymbol() {
        assertThatNullPointerException().isThrownBy(() -> new Symbols("+", "x", "!", "-", ".", null))
                .withMessage("cancelled");
    }

}
