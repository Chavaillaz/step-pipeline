package com.chavaillaz.pipeline.mutiny;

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
import java.util.concurrent.atomic.AtomicReference;

import io.smallrye.mutiny.Uni;
import io.smallrye.mutiny.helpers.test.UniAssertSubscriber;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.summary.RecordingWriter;

@DisplayName("Mutiny pipeline nesting another")
class MutinyPipelineNestedTest {

    final ManualTicker ticker = new ManualTicker();
    final RecordingWriter writer = new RecordingWriter();
    final PipelineOptions options = ticker.options(writer);

    final MutinyPipeline<Integer, Integer> validation = MutinyPipeline.<Integer>builder("order-validation")
            .options(options)
            .check("currency", amount -> true, "unknown currency")
            .check("amount", amount -> amount > 0, "amount must be positive")
            .map("scale", amount -> amount * 10)
            .build();

    static <T> UniAssertSubscriber<T> subscribe(Uni<T> uni) {
        return uni.subscribe().withSubscriber(UniAssertSubscriber.create());
    }

    MutinyPipeline<String, Integer> intake(MutinyPipeline<Integer, Integer> nested) {
        return MutinyPipeline.<String>builder("order-intake")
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
            subscribe(intake(validation).run("4")).awaitItem().assertItem(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SUCCEEDED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
        }

        @Test
        @DisplayName("Passes the value on unchanged when declared as a step, which a condition can skip")
        void keepsValue() {
            MutinyPipeline<String, Integer> intake = MutinyPipeline.<String>builder("order-intake")
                    .options(options)
                    .map("parse", Integer::parseInt)
                    .step("validate", validation).when(amount -> amount < 100)
                    .map("persist", amount -> amount + 1)
                    .build();

            subscribe(intake.run("4")).awaitItem().assertItem(5);
            subscribe(intake.run("400")).awaitItem().assertItem(401);
            subscribe(intake.run("-5")).awaitFailure().assertFailedWith(RejectedException.class,
                    "order-intake rejected by validate/amount: amount must be positive");

            List<RunReport> reports = writer.reports();
            assertThat(outcomes(step(reports.get(0), "validate").nested())).containsExactly(
                    tuple("currency", SUCCEEDED), tuple("amount", SUCCEEDED), tuple("scale", SUCCEEDED));
            assertThat(outcomes(reports.get(1))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", SKIPPED), tuple("persist", SUCCEEDED));
            assertThat(outcomes(reports.get(2))).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", REJECTED), tuple("persist", NOT_RUN));
        }

        @Test
        @DisplayName("Rejects its step with the reasons of the nested run, which stops the run")
        void rejects() {
            subscribe(intake(validation).run("-5")).awaitFailure().assertFailedWith(RejectedException.class,
                    "order-intake [ORD--5] rejected by validate/amount: amount must be positive");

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
            MutinyPipeline<Integer, Integer> screening = MutinyPipeline.<Integer>builder("screening")
                    .options(options.toBuilder().rejectOn(IllegalArgumentException.class).build())
                    .flatMap("lookup", amount -> Uni.createFrom().<Integer>failure(blocked))
                    .build();

            subscribe(intake(screening).run("4")).awaitFailure(error -> assertThat(error).isSameAs(blocked));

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
            MutinyPipeline<Integer, Integer> failing = MutinyPipeline.<Integer>builder("failing")
                    .options(options)
                    .flatMap("call", amount -> Uni.createFrom().<Integer>failure(down))
                    .build();

            subscribe(intake(failing).run("4")).awaitFailure(error -> assertThat(error).isSameAs(down));

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.FAILED);
            assertThat(step(report, "validate").error()).isSameAs(down);
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("call", FAILED));
        }

        @Test
        @DisplayName("Cancels the nested run with its step, writing one summary")
        void cancels() {
            MutinyPipeline<Integer, Integer> waiting = MutinyPipeline.<Integer>builder("waiting")
                    .options(options)
                    .flatMap("wait", amount -> Uni.createFrom().<Integer>nothing())
                    .build();

            subscribe(intake(waiting).run("4")).awaitSubscription().cancel();

            RunReport report = writer.single();
            assertThat(report.outcome()).isEqualTo(Outcome.CANCELLED);
            assertThat(outcomes(report)).containsExactly(
                    tuple("parse", SUCCEEDED), tuple("validate", CANCELLED), tuple("persist", NOT_RUN));
            assertThat(outcomes(step(report, "validate").nested())).containsExactly(tuple("wait", CANCELLED));
        }

        @Test
        @DisplayName("Puts the path of a nested step in MDC, with the name and key of the outer run")
        void putsPathInMdc() {
            AtomicReference<@Nullable Map<String, String>> fields = new AtomicReference<>();
            MutinyPipeline<Integer, Integer> nested = MutinyPipeline.<Integer>builder("order-validation")
                    .options(options)
                    .flatMap("amount", amount -> Uni.createFrom().item(() -> {
                        fields.set(MDC.getCopyOfContextMap());
                        return amount;
                    }))
                    .build();

            subscribe(intake(nested).run("4")).awaitItem().assertItem(5);

            assertThat(fields.get())
                    .containsEntry("pipeline.step", "validate/amount")
                    .containsEntry("pipeline.name", "order-intake")
                    .containsEntry("pipeline.key", "ORD-4");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

    }

    @Nested
    @DisplayName("Body")
    class Body {

        @Test
        @DisplayName("Gives the body the value of the nested run, whose report its step carries")
        void runsNested() {
            MutinyPipeline<String, Integer> intake = MutinyPipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .onItem().transform(amount -> amount + 1));

            subscribe(intake.run("4")).awaitItem().assertItem(41);

            RunReport report = writer.single();
            assertThat(outcomes(report)).containsExactly(tuple("validate", SUCCEEDED));
            assertThat(outcomes(step(report, "validate").nested())).hasSize(3);
        }

        @Test
        @DisplayName("Fails with a rejection of the nested run, which rejects its step")
        void rejects() {
            MutinyPipeline<String, Integer> intake = MutinyPipeline.<String>builder("order-intake")
                    .options(options)
                    .body((input, run) -> run.pipeline("validate", validation, Integer.parseInt(input))
                            .chain(amount -> Uni.createFrom().item(amount).plug(run.step("persist"))));

            subscribe(intake.run("-5")).awaitFailure().assertFailedWith(RejectedException.class,
                    "order-intake rejected by validate/amount: amount must be positive");
            assertThat(outcomes(writer.single())).containsExactly(tuple("validate", REJECTED));
        }

    }

}
