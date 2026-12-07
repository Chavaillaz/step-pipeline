package com.chavaillaz.pipeline.reactor;

import static com.chavaillaz.pipeline.Reports.outcomes;
import static com.chavaillaz.pipeline.Reports.step;
import static com.chavaillaz.pipeline.StepOutcome.CANCELLED;
import static com.chavaillaz.pipeline.StepOutcome.FAILED;
import static com.chavaillaz.pipeline.StepOutcome.NOT_RUN;
import static com.chavaillaz.pipeline.StepOutcome.REJECTED;
import static com.chavaillaz.pipeline.StepOutcome.SKIPPED;
import static com.chavaillaz.pipeline.StepOutcome.SUCCEEDED;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.tuple;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Reactor pipeline nesting another")
class ReactorPipelineNestedTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final ReactorPipeline<Integer, Integer> validation = ReactorPipeline.<Integer>builder("order-validation")
            .options(options)
            .check("currency", amount -> true, "unknown currency")
            .check("amount", amount -> amount > 0, "amount must be positive")
            .map("scale", amount -> amount * 10)
            .build();

    ReactorPipeline<String, Integer> intake(ReactorPipeline<Integer, Integer> nested) {
        return ReactorPipeline.<String>builder("order-intake")
                .options(options)
                .key(value -> "ORD-" + value)
                .map("parse", Integer::parseInt)
                .pipeline("validate", nested)
                .map("persist", amount -> amount + 1)
                .build();
    }

    @Nested
    @DisplayName("Declared")
    class Declared {

        @Test
        @DisplayName("Gives the next steps the value of the nested run, whose report its step carries")
        void runsNested() {
            StepVerifier.create(intake(validation).run("4")).expectNext(41).verifyComplete();

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SUCCEEDED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
        }

        @Test
        @DisplayName("Makes the first nested step current for the code its publisher runs once requested")
        void keepsNestedStepWhenRequested() {
            ReactorPipeline<Integer, Integer> lookup = ReactorPipeline.<Integer>builder("lookup")
                    .options(options)
                    .flatMap("read", amount -> Mono.fromCallable(() -> {
                        StepContext.current().attribute("read", amount);
                        return amount;
                    }))
                    .map("scale", amount -> amount * 10)
                    .build();

            StepVerifier.create(intake(lookup).run("4")).expectNext(41).verifyComplete();

            RunReport report = writer.single();
            assertThat(step(report, "validate").attributes()).isEmpty();
            assertThat(step(report, "validate/read").attributes()).containsEntry("read", 4);
        }

        @Test
        @DisplayName("Passes the value on unchanged when declared as a step, which a condition can skip")
        void keepsValue() {
            ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("order-intake")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("validate", validation).when(amount -> amount < 100)
                    .map("persist", amount -> amount + 1)
                    .build();

            StepVerifier.create(intake.run("4")).expectNext(5).verifyComplete();
            StepVerifier.create(intake.run("400")).expectNext(401).verifyComplete();
            StepVerifier.create(intake.run("-5"))
                    .expectErrorSatisfies(error -> assertThat(error)
                            .isInstanceOf(RejectedException.class)
                            .hasMessage("order-intake rejected by validate/amount: amount must be positive"))
                    .verify();

            List<RunReport> reports = writer.reports();
            assertThat(outcomes(step(reports.get(0), "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
            assertThat(outcomes(reports.get(1))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SKIPPED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(reports.get(2))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Passes the value on when declared as a step whose nested body completes empty")
        void keepsValueOfEmptyRun() {
            ReactorPipeline<Integer, Integer> silent = ReactorPipeline.<Integer>builder("silent")
                    .options(options)
                    .body((amount, run) -> Mono.<Integer>empty());
            ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("order-intake")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("audit", silent)
                    .build();

            StepVerifier.create(intake.run("4")).expectNext(4).verifyComplete();

            assertThat(outcomes(writer.single())).containsExactly(tuple("parse", SUCCEEDED), tuple("audit", SUCCEEDED));
        }

        @Test
        @DisplayName("Rejects its step with the reasons of the nested run, which stops the run")
        void rejects() {
            StepVerifier.create(intake(validation).run("-5"))
                    .expectErrorSatisfies(error -> assertThat(error)
                            .isInstanceOf(RejectedException.class)
                            .hasMessage("order-intake [ORD--5] rejected by validate/amount: amount must be positive"))
                    .verify();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", REJECTED), tuple("scale", NOT_RUN));
        }

        @Test
        @DisplayName("Rejects its step with the exception of a nested run rejecting it, whatever its own options")
        void rejectsWithException() {
            IllegalArgumentException blocked = new IllegalArgumentException("blocked customer");
            ReactorPipeline<Integer, Integer> screening = ReactorPipeline.<Integer>builder("screening")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .flatMap("lookup", amount -> Mono.<Integer>error(blocked))
                    .build();

            StepVerifier.create(intake(screening).run("4")).expectErrorMatches(error -> error == blocked).verify();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
            assertThat(step(report, "validate").outcome()).isEqualTo(REJECTED);
            assertThat(step(report, "validate").error()).isSameAs(blocked);
            assertThat(step(report, "validate").reason()).isEqualTo("blocked customer");
        }

        @Test
        @DisplayName("Fails its step with the exception the nested run failed with")
        void fails() {
            IllegalStateException down = new IllegalStateException("service down");
            ReactorPipeline<Integer, Integer> failing = ReactorPipeline.<Integer>builder("failing")
                    .options(options)
                    .flatMap("call", amount -> Mono.<Integer>error(down))
                    .build();

            StepVerifier.create(intake(failing).run("4")).expectErrorMatches(error -> error == down).verify();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(step(report, "validate").error()).isSameAs(down);
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("call", FAILED));
        }

        @Test
        @DisplayName("Fails its step when the nested run produces no value")
        void failsEmpty() {
            ReactorPipeline<Integer, Integer> empty = ReactorPipeline.<Integer>builder("empty")
                    .options(options)
                    .body((amount, run) -> Mono.<Integer>empty().transform(run.step("lookup")));

            StepVerifier.create(intake(empty).run("4")).expectError(NoSuchElementException.class).verify();

            assertThat(step(writer.single(), "validate").outcome()).isEqualTo(FAILED);
        }

        @Test
        @DisplayName("Cancels the nested run with its step, writing one summary")
        void cancels() {
            ReactorPipeline<Integer, Integer> waiting = ReactorPipeline.<Integer>builder("waiting")
                    .options(options)
                    .flatMap("wait", amount -> Mono.<Integer>never())
                    .build();

            intake(waiting).run("4").subscribe().dispose();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", CANCELLED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("wait", CANCELLED));
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Gives the body the value of the nested run, whose report its step carries")
        void runsNested() {
            ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .map(amount -> amount + 1));

            StepVerifier.create(intake.run("4")).expectNext(41).verifyComplete();

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("validate", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).hasSize(3);
        }

        @Test
        @DisplayName("Fails with a rejection of the nested run, which rejects its step")
        void rejects() {
            ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .flatMap(amount -> Mono.just(amount).transform(run.step("persist"))));

            StepVerifier.create(intake.run("-5"))
                    .expectErrorMessage("order-intake rejected by validate/amount: amount must be positive")
                    .verify();
            assertThat(outcomes(writer.single())).containsExactly(tuple("validate", REJECTED));
        }

        @Test
        @DisplayName("Runs the nested pipeline anew at each subscription, such as a retry")
        void retries() {
            AtomicInteger calls = new AtomicInteger();
            ReactorPipeline<Integer, Integer> flaky = ReactorPipeline.<Integer>builder("flaky")
                    .options(options)
                    .flatMap("call", amount -> calls.incrementAndGet() == 1
                            ? Mono.<Integer>error(new IllegalStateException("timeout"))
                            : Mono.just(amount))
                    .build();
            ReactorPipeline<String, Integer> intake = ReactorPipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("load", flaky, Integer.parseInt(input)).retry(1));

            StepVerifier.create(intake.run("4")).expectNext(4).verifyComplete();

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("load", FAILED), tuple("load", SUCCEEDED));
            assertThat(outcomes(report.steps().get(0).nested())).containsExactly(tuple("call", FAILED));
            assertThat(outcomes(report.steps().get(1).nested())).containsExactly(tuple("call", SUCCEEDED));
        }

        @Test
        @DisplayName("Puts the path of a nested step in MDC, with the name and key of the outer run")
        void putsPathInMdc() {
            AtomicReference<@Nullable Map<String, String>> fields = new AtomicReference<>();
            ReactorPipeline<Integer, Integer> nested = ReactorPipeline.<Integer>builder("order-validation")
                    .options(options)
                    .body((amount, run) -> Mono.fromCallable(() -> {
                        fields.set(MDC.getCopyOfContextMap());
                        return amount;
                    }).transform(run.step("amount")));

            StepVerifier.create(intake(nested).run("4")).expectNext(5).verifyComplete();

            assertThat(fields.get())
                    .containsEntry("pipeline.step", "validate/amount")
                    .containsEntry("pipeline.name", "order-intake")
                    .containsEntry("pipeline.key", "ORD-4");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

    }

}
