package com.chavaillaz.pipeline.internal;

import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeoutException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import com.chavaillaz.pipeline.Note;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepOutcome;
import com.chavaillaz.pipeline.StepResult;
import com.chavaillaz.pipeline.summary.SummaryFormat;
import com.chavaillaz.pipeline.summary.Symbols;

@DisplayName("Summary text")
class SummaryTextTest {

    static StepResult step(String name, StepOutcome outcome, long millis) {
        return new StepResult(name, outcome, Duration.ZERO, Duration.ofMillis(millis), null, null, Map.of(), List.of(),
                null);
    }

    static StepResult rejected(String name, long millis, String reason) {
        return new StepResult(name, REJECTED, Duration.ZERO, Duration.ofMillis(millis), reason, null, Map.of(),
                List.of(), null);
    }

    static StepResult nesting(StepResult step, RunReport nested) {
        return new StepResult(step.name(), step.outcome(), step.start(), step.duration(), step.reason(), step.error(),
                step.attributes(), step.notes(), nested);
    }

    static RunReport intake(RunReport validation) {
        return new RunReport("order-intake", "ORD-1", Outcome.REJECTED, Duration.ofMillis(5),
                List.of(step("parse", SUCCEEDED, 2),
                        nesting(rejected("validate", 3, "amount must be positive"), validation),
                        StepResult.of("persist", NOT_RUN)),
                Map.of(), List.of(), "amount must be positive", null);
    }

    static RunReport validation() {
        return new RunReport("order-validation", null, Outcome.REJECTED, Duration.ofMillis(3),
                List.of(step("currency", SUCCEEDED, 1), rejected("amount", 1, "amount must be positive"),
                        StepResult.of("limit", NOT_RUN)),
                Map.of("rules", 3), List.of(), "amount must be positive", null);
    }

    @Test
    @DisplayName("Writes the steps of a nested run within brackets after its step, naming the path deciding the run")
    void nestsInline() {
        assertThat(SummaryText.render(intake(validation()), PipelineOptions.defaults()))
                .isEqualTo("order-intake [ORD-1] rejected by validate/amount in 5.0 ms: ✔ parse 2.0 ms, "
                        + "✘ validate 3.0 ms (rules=3) [✔ currency 1.0 ms, ✘ amount 1.0 ms (amount must be positive), "
                        + "· limit], · persist");
    }

    @Test
    @DisplayName("Indents the steps of a nested run under its step in a table")
    void nestsTable() {
        PipelineOptions options = PipelineOptions.builder().format(SummaryFormat.TABLE).build();

        assertThat(SummaryText.render(intake(validation()), options)).isEqualTo("""
                order-intake [ORD-1] rejected by validate/amount in 5.0 ms
                  ✔ parse       2.0 ms
                  ✘ validate    3.0 ms  rules=3
                    ✔ currency  1.0 ms
                    ✘ amount    1.0 ms  amount must be positive
                    · limit
                  · persist""");
    }

    @Test
    @DisplayName("Indents the steps of a nested run under its step in a list")
    void nestsList() {
        PipelineOptions options = PipelineOptions.builder().format(SummaryFormat.LIST).build();

        assertThat(SummaryText.render(intake(validation()), options)).isEqualTo("""
                order-intake [ORD-1] rejected by validate/amount in 5.0 ms
                  ✔ parse 2.0 ms
                  ✘ validate 3.0 ms (rules=3)
                    ✔ currency 1.0 ms
                    ✘ amount 1.0 ms (amount must be positive)
                    · limit
                  · persist""");
    }

    @Test
    @DisplayName("Joins the steps of a nested run to its step by the lines of a tree")
    void nestsTree() {
        PipelineOptions options = PipelineOptions.builder().format(SummaryFormat.TREE).build();

        assertThat(SummaryText.render(intake(validation()), options)).isEqualTo("""
                order-intake [ORD-1] rejected by validate/amount in 5.0 ms
                ├─ ✔ parse        2.0 ms
                ├─ ✘ validate     3.0 ms  rules=3
                │  ├─ ✔ currency  1.0 ms
                │  ├─ ✘ amount    1.0 ms  amount must be positive
                │  └─ · limit
                └─ · persist""");
    }

    @Test
    @DisplayName("Draws the lines of a tree in ASCII only when every symbol is")
    void drawsAsciiTree() {
        PipelineOptions ascii = PipelineOptions.builder().format(SummaryFormat.TREE).symbols(Symbols.ASCII).build();
        PipelineOptions mixed = ascii.toBuilder().symbols(new Symbols("+", "✘", "!", "-", ".", "/")).build();

        assertThat(SummaryText.render(intake(validation()), ascii)).isEqualTo("""
                order-intake [ORD-1] rejected by validate/amount in 5.0 ms
                |-- + parse         2.0 ms
                |-- x validate      3.0 ms  rules=3
                |   |-- + currency  1.0 ms
                |   |-- x amount    1.0 ms  amount must be positive
                |   `-- . limit
                `-- . persist""");
        assertThat(SummaryText.render(intake(validation()), mixed)).contains("\n├─ ✘ validate", "\n└─ . persist");
    }

    @Test
    @DisplayName("Aligns the columns of a table whose symbols differ in width")
    void alignsSymbols() {
        PipelineOptions options = PipelineOptions.builder()
                .format(SummaryFormat.TABLE)
                .symbols(new Symbols("ok", "rejected", "failed", "skipped", "-", "cancelled"))
                .build();

        assertThat(SummaryText.render(intake(validation()), options)).isEqualTo("""
                order-intake [ORD-1] rejected by validate/amount in 5.0 ms
                  ok       parse       2.0 ms
                  rejected validate    3.0 ms  rules=3
                    ok       currency  1.0 ms
                    rejected amount    1.0 ms  amount must be positive
                    -        limit
                  -        persist""");
    }

    @Test
    @DisplayName("Counts the steps of a nested run apart from the step running it when collapsing them")
    void collapsesNested() {
        RunReport checks = new RunReport("checks", null, Outcome.SUCCEEDED, Duration.ofMillis(3),
                List.of(step("x", SUCCEEDED, 1), step("y", SUCCEEDED, 1),
                        step("z", SUCCEEDED, 1)),
                Map.of(), List.of(), null, null);
        RunReport report = new RunReport("collapsed", null, Outcome.SUCCEEDED, Duration.ofMillis(6),
                List.of(step("a", SUCCEEDED, 1), step("b", SUCCEEDED, 1),
                        nesting(step("checks", SUCCEEDED, 3), checks), step("c", SUCCEEDED, 1)),
                Map.of(), List.of(), null, null);

        assertThat(SummaryText.render(report, PipelineOptions.builder().collapseSteps(true).build()))
                .isEqualTo("collapsed succeeded in 6.0 ms: ✔ 2 steps 2.0 ms, ✔ checks 3.0 ms [✔ 3 steps 3.0 ms], "
                        + "✔ c 1.0 ms");
    }

    @Test
    @DisplayName("Gives the reason of a nested run ended outside of its steps to the step running it")
    void nestsReasonOutsideSteps() {
        RunReport screening = new RunReport("screening", null, Outcome.REJECTED, Duration.ofMillis(1),
                List.of(step("lookup", SUCCEEDED, 1)), Map.of(), List.of(), "blocked customer", null);
        RunReport report = new RunReport("intake", null, Outcome.REJECTED, Duration.ofMillis(1),
                List.of(nesting(rejected("screen", 1, "blocked customer"), screening)),
                Map.of(), List.of(), "blocked customer", null);

        assertThat(SummaryText.render(report, PipelineOptions.defaults()))
                .isEqualTo("intake rejected by screen in 1.0 ms: ✘ screen 1.0 ms (blocked customer) [✔ lookup 1.0 ms]");
    }

    @Test
    @DisplayName("Gives its own reason to a step whose nested run was cancelled, such as at the deadline of its group")
    void nestsCancelledRun() {
        RunReport checks = new RunReport("checks", null, Outcome.CANCELLED, Duration.ofMillis(10),
                List.of(step("a", SUCCEEDED, 1), step("slow", CANCELLED, 9)), Map.of(), List.of(), null, null);
        TimeoutException error = new TimeoutException("The step x did not end within 10 ms");
        StepResult late = new StepResult("x", FAILED, Duration.ZERO, Duration.ofMillis(12), Results.describe(error),
                error, Map.of(), List.of(), checks);
        RunReport report = new RunReport("outer", null, Outcome.FAILED, Duration.ofMillis(13),
                List.of(late, step("y", SUCCEEDED, 1)), Map.of(), List.of(), late.reason(), error);

        assertThat(SummaryText.render(report, PipelineOptions.defaults()))
                .isEqualTo("outer failed at x/slow in 13 ms: ⚠ x 12 ms (TimeoutException: The step x did not end "
                        + "within 10 ms) [✔ a 1.0 ms, ⊘ slow 9.0 ms], ✔ y 1.0 ms");
    }

    @Test
    @DisplayName("Puts the attributes of a nested run, and the path of the step deciding it, in the fields")
    void nestsFields() {
        assertThat(SummaryLog.fields(intake(validation()), PipelineOptions.defaults()))
                .containsEntry("pipeline.rules", "3")
                .containsEntry("pipeline.step", "validate/amount")
                .containsEntry("pipeline.name", "order-intake");
    }

    @Test
    @DisplayName("Names the step running when a run was cancelled")
    void cancelled() {
        RunReport report = new RunReport("stream", "K", Outcome.CANCELLED, Duration.ofMillis(12),
                List.of(step("fetch", SUCCEEDED, 2), step("wait", CANCELLED, 10),
                        StepResult.of("send", NOT_RUN)),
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
    @DisplayName("Writes a value spanning lines on one line, escaping its line breaks and control characters")
    void escapesLineBreaks() {
        IllegalArgumentException error = new IllegalArgumentException("Unexpected character\r\n at line 1");
        StepResult parse = new StepResult("parse", FAILED, Duration.ZERO, Duration.ofMillis(1),
                "IllegalArgumentException: Unexpected character\r\n at line 1", error, Map.of("raw", "a\tb"),
                List.of(Note.of("read {}", "\u001b[31mred\u2028")), null);
        RunReport report = new RunReport("parsing", "ORD-1\nINFO forged", Outcome.FAILED, Duration.ofMillis(1),
                List.of(parse, StepResult.of("persist", NOT_RUN)), Map.of(), List.of(),
                parse.reason(), error);

        assertThat(SummaryText.render(report, PipelineOptions.builder().format(SummaryFormat.LIST).build()))
                .isEqualTo("""
                        parsing [ORD-1\\nINFO forged] failed at parse in 1.0 ms
                          ⚠ parse 1.0 ms (IllegalArgumentException: Unexpected character\\r\\n at line 1; raw=a\\tb; \
                        read \\u001b[31mred\\u2028)
                          · persist""");
        assertThat(SummaryLog.fields(report, PipelineOptions.defaults()))
                .containsEntry("pipeline.key", "ORD-1\nINFO forged");
    }

    @Test
    @DisplayName("Writes a name spanning lines on one line, such as the one of a step named after the input")
    void escapesNames() {
        StepResult item = new StepResult("item\nINFO forged", REJECTED, Duration.ZERO, Duration.ofMillis(1),
                "unknown item", null, Map.of("sku\r", "A-1"), List.of(), null);
        RunReport report = new RunReport("stock\tcheck", null, Outcome.REJECTED, Duration.ofMillis(1),
                List.of(item), Map.of(), List.of(), "unknown item", null);

        assertThat(SummaryText.render(report, PipelineOptions.builder().format(SummaryFormat.LIST).build()))
                .isEqualTo("""
                        stock\\tcheck rejected by item\\nINFO forged in 1.0 ms
                          ✘ item\\nINFO forged 1.0 ms (unknown item; sku\\r=A-1)""");
    }

    @Test
    @DisplayName("Keeps a character whole when cutting a value short")
    void keepsCharacters() {
        PipelineOptions options = PipelineOptions.builder().maxValueLength(2).build();

        assertThat(SummaryText.truncate("a😀b", options)).isEqualTo("a...");
        assertThat(SummaryText.truncate("ab", options)).isEqualTo("ab");
    }

}
