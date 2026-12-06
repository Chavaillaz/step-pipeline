package com.chavaillaz.pipeline;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatNullPointerException;

import java.time.Duration;
import java.util.function.Predicate;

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
        assertThat(options.slowRun()).isNull();
        assertThat(options.slowRunLevel()).isEqualTo(Level.WARN);
        assertThat(options.isSlow(Duration.ofDays(1))).isFalse();
        assertThat(options.summaryWriter()).isNull();
        assertThat(options.observers()).isEmpty();
        assertThat(options.isRejection(new IllegalArgumentException("not given"))).isFalse();
        long before = System.nanoTime();
        assertThat(options.ticker().getAsLong()).isBetween(before, System.nanoTime());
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
                .slowRun(Duration.ofSeconds(1), Level.ERROR)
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
        assertThat(copy.slowRun()).isEqualTo(Duration.ofSeconds(1));
        assertThat(copy.slowRunLevel()).isEqualTo(Level.ERROR);
        assertThat(copy.summaryWriter()).isSameAs(writer);
        assertThat(copy.observers()).containsExactly(observer);
        assertThat(copy.isRejection(new IllegalArgumentException("given"))).isTrue();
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
    @DisplayName("Tells a rejection from a failure by a condition on the exception")
    void tellsRejectionsByCondition() {
        PipelineOptions options = PipelineOptions.builder()
                .rejectOn(error -> error instanceof IllegalStateException && "blocked".equals(error.getMessage()))
                .build();

        assertThat(options.isRejection(new IllegalStateException("blocked"))).isTrue();
        assertThat(options.isRejection(new IllegalStateException("down"))).isFalse();
    }

    @Test
    @DisplayName("Takes an exception for a failure when a condition fails on it")
    void failsCondition() {
        PipelineOptions options = PipelineOptions.builder()
                .rejectOn(error -> error.getMessage().startsWith("client"))
                .build();

        assertThat(options.isRejection(new IllegalStateException())).isFalse();
    }

    @Test
    @DisplayName("Tells a slow run by its duration, longer than the one given")
    void tellsSlowRuns() {
        PipelineOptions options = PipelineOptions.builder().slowRun(Duration.ofSeconds(1), Level.WARN).build();

        assertThat(options.isSlow(Duration.ofMillis(1001))).isTrue();
        assertThat(options.isSlow(Duration.ofSeconds(1))).isFalse();
    }

    @Test
    @DisplayName("Refuses a duration of slow runs that is not positive")
    void refusesSlowRun() {
        PipelineOptions.Builder builder = PipelineOptions.builder();

        assertThatIllegalArgumentException().isThrownBy(() -> builder.slowRun(Duration.ZERO, Level.WARN));
        assertThatIllegalArgumentException().isThrownBy(() -> builder.slowRun(Duration.ofMillis(-1), Level.WARN));
    }

    @Test
    @DisplayName("Refuses a length kept that is not positive, one character being the shortest")
    void refusesLength() {
        assertThatIllegalArgumentException().isThrownBy(() -> PipelineOptions.builder().maxValueLength(0));
        assertThat(PipelineOptions.builder().maxValueLength(1).build().maxValueLength()).isEqualTo(1);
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

    @Test
    @DisplayName("Refuses a missing setting, naming it")
    void refusesMissingSetting() {
        PipelineOptions.Builder builder = PipelineOptions.builder();

        assertThatNullPointerException().isThrownBy(() -> builder.format(null)).withMessage("format");
        assertThatNullPointerException().isThrownBy(() -> builder.level(null, Level.INFO)).withMessage("outcome");
        assertThatNullPointerException().isThrownBy(() -> builder.level(Outcome.FAILED, null)).withMessage("level");
        assertThatNullPointerException().isThrownBy(() -> builder.symbols(null)).withMessage("symbols");
        assertThatNullPointerException().isThrownBy(() -> builder.fieldPrefix(null)).withMessage("fieldPrefix");
        assertThatNullPointerException().isThrownBy(() -> builder.summaryWriter(null)).withMessage("summaryWriter");
        assertThatNullPointerException().isThrownBy(() -> builder.observer(null)).withMessage("observer");
        assertThatNullPointerException().isThrownBy(() -> builder.ticker(null)).withMessage("ticker");
        assertThatNullPointerException().isThrownBy(() -> builder.slowRun(null, Level.WARN)).withMessage("threshold");
        assertThatNullPointerException().isThrownBy(() -> builder.slowRun(Duration.ofSeconds(1), null))
                .withMessage("level");
        assertThatNullPointerException().isThrownBy(() -> builder.rejectOn((Class<? extends Throwable>) null))
                .withMessage("type");
        assertThatNullPointerException().isThrownBy(() -> builder.rejectOn((Predicate<Throwable>) null))
                .withMessage("condition");
    }

    @Test
    @DisplayName("Keeps the settings it was built with when its builder changes afterward")
    void keepsSettings() {
        PipelineOptions.Builder builder = PipelineOptions.builder().level(Outcome.FAILED, Level.WARN);
        PipelineOptions options = builder.build();

        builder.level(Outcome.FAILED, Level.DEBUG).rejectOn(IllegalArgumentException.class);

        assertThat(options.level(Outcome.FAILED)).isEqualTo(Level.WARN);
        assertThat(options.isRejection(new IllegalArgumentException("late"))).isFalse();
    }

}
