package com.chavaillaz.pipeline.summary;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.logging.log4j.core.config.Configurator;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import com.chavaillaz.pipeline.Endless;
import com.chavaillaz.pipeline.LogCapture;
import com.chavaillaz.pipeline.ManualTicker;
import com.chavaillaz.pipeline.Outcome;
import com.chavaillaz.pipeline.Pipeline;
import com.chavaillaz.pipeline.PipelineOptions;
import com.chavaillaz.pipeline.RejectedException;
import com.chavaillaz.pipeline.RejectionPolicy;
import com.chavaillaz.pipeline.RunReport;
import com.chavaillaz.pipeline.StepContext;
import com.chavaillaz.pipeline.reactor.ReactorPipeline;

@DisplayName("Summary")
class SummaryTest {

    static final String LOGGER = "com.chavaillaz.pipeline.order-intake";

    @RegisterExtension
    final LogCapture logs = new LogCapture();

    final ManualTicker ticker = new ManualTicker();

    Pipeline<String, Integer> intake(PipelineOptions options) {
        return Pipeline.<String>builder("order-intake")
                .options(options.toBuilder().ticker(ticker).build())
                .key(value -> "ORD-" + value)
                .map("parse", value -> {
                    ticker.advanceMillis(2);
                    return Integer.parseInt(value);
                })
                .check("validate", amount -> {
                    ticker.advanceMillis(0.1);
                    return amount > 0;
                }, "amount must be positive")
                .map("enrich", amount -> {
                    ticker.advanceMillis(31);
                    StepContext.current().attribute("customer", "C-42");
                    return amount;
                })
                .step("persist", amount -> ticker.advanceMillis(14))
                .build();
    }

    @Nested
    @DisplayName("On one line")
    class Line {

        final Pipeline<String, Integer> pipeline = intake(PipelineOptions.defaults());

        @Test
        @DisplayName("Lists each step of a run that succeeded, with its duration and attributes, at INFO")
        void succeeded() {
            pipeline.run("4711");

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.INFO);
            assertThat(event.getThrown()).isNull();
            assertThat(event.getMessage().getFormattedMessage()).isEqualTo("order-intake [ORD-4711] succeeded in 47 ms: "
                    + "✔ parse 2.0 ms, ✔ validate 0.1 ms, ✔ enrich 31 ms (customer=C-42), ✔ persist 14 ms");
        }

        @Test
        @DisplayName("Names the step that rejected a run and its reason, and the steps it never reached, at WARN")
        void rejected() {
            assertThatThrownBy(() -> pipeline.run("-5")).isInstanceOf(RejectedException.class);

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getThrown()).isNull();
            assertThat(event.getMessage().getFormattedMessage()).isEqualTo("order-intake [ORD--5] rejected by validate "
                    + "in 2.1 ms: ✔ parse 2.0 ms, ✘ validate 0.1 ms (amount must be positive), · enrich, · persist");
        }

        @Test
        @DisplayName("Logs no stack trace for a run rejected with an exception of the application")
        void rejectedWithException() {
            Pipeline<String, Integer> parsing = Pipeline.<String>builder("parsing")
                    .options(PipelineOptions.builder().ticker(ticker).rejectOn(NumberFormatException.class).build())
                    .map("parse", Integer::parseInt)
                    .build();

            assertThatThrownBy(() -> parsing.run("four")).isInstanceOf(NumberFormatException.class);

            LogEvent event = logs.single("com.chavaillaz.pipeline.parsing");
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getThrown()).isNull();
        }

        @Test
        @DisplayName("Writes the steps of a nested pipeline within its step, and no summary of its own")
        void nested() {
            Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .check("currency", amount -> true, "unknown currency")
                    .check("amount", amount -> {
                        ticker.advanceMillis(0.1);
                        return amount > 0;
                    }, "amount must be positive")
                    .build();
            Pipeline<String, Integer> nesting = Pipeline.<String>builder("order-intake")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .key(value -> "ORD-" + value)
                    .map("parse", value -> {
                        ticker.advanceMillis(2);
                        return Integer.parseInt(value);
                    })
                    .pipeline("validate", validation)
                    .step("persist", amount -> ticker.advanceMillis(14))
                    .build();

            nesting.evaluate("-5");

            assertThat(logs.message(LOGGER)).isEqualTo("order-intake [ORD--5] rejected by validate/amount in 2.1 ms: "
                    + "✔ parse 2.0 ms, ✘ validate 0.1 ms [✔ currency <0.1 ms, ✘ amount 0.1 ms "
                    + "(amount must be positive)], · persist");
            assertThat(logs.fields(LOGGER)).containsEntry("pipeline.step", "validate/amount");
            assertThat(logs.events("com.chavaillaz.pipeline.order-validation")).isEmpty();
        }

        @Test
        @DisplayName("Names the step a run failed at, with the exception in the same event, at ERROR")
        void failed() {
            assertThatThrownBy(() -> pipeline.run("abc")).isInstanceOf(NumberFormatException.class);

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
            assertThat(event.getThrown()).isInstanceOf(NumberFormatException.class);
            assertThat(event.getMessage().getFormattedMessage()).isEqualTo("order-intake [ORD-abc] failed at parse in "
                    + "2.0 ms: ⚠ parse 2.0 ms (NumberFormatException: For input string: \"abc\"), "
                    + "· validate, · enrich, · persist");
        }

    }

    @Nested
    @DisplayName("Layout")
    class Layout {

        @Test
        @DisplayName("Lays each step on a line of its own in columns as a table")
        void table() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder().format(SummaryFormat.TABLE).build());

            pipeline.evaluate("-5");

            assertThat(logs.message(LOGGER)).isEqualTo("""
                    order-intake [ORD--5] rejected by validate in 2.1 ms
                      ✔ parse     2.0 ms
                      ✘ validate  0.1 ms  amount must be positive
                      · enrich
                      · persist""");
        }

        @Test
        @DisplayName("Lays each step on a line of its own as written on one line in a list")
        void list() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder().format(SummaryFormat.LIST).build());

            pipeline.evaluate("-5");

            assertThat(logs.message(LOGGER)).isEqualTo("""
                    order-intake [ORD--5] rejected by validate in 2.1 ms
                      ✔ parse 2.0 ms
                      ✘ validate 0.1 ms (amount must be positive)
                      · enrich
                      · persist""");
        }

        @Test
        @DisplayName("Lays each step on a line of its own in columns, joined to the run by the lines of a tree")
        void tree() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder().format(SummaryFormat.TREE).build());

            pipeline.evaluate("-5");

            assertThat(logs.message(LOGGER)).isEqualTo("""
                    order-intake [ORD--5] rejected by validate in 2.1 ms
                    ├─ ✔ parse     2.0 ms
                    ├─ ✘ validate  0.1 ms  amount must be positive
                    ├─ · enrich
                    └─ · persist""");
        }

        @Test
        @DisplayName("Draws when each step ran on a bar after its duration, the run spanning 20 characters")
        void timeline() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder()
                    .format(SummaryFormat.TIMELINE)
                    .build());

            pipeline.evaluate("5");

            assertThat(logs.message(LOGGER)).isEqualTo("""
                    order-intake [ORD-5] succeeded in 47 ms
                    ├─ ✔ parse     2.0 ms  ▉
                    ├─ ✔ validate  0.1 ms   ▏
                    ├─ ✔ enrich     31 ms   █████████████        customer=C-42
                    └─ ✔ persist    14 ms                ██████""");
        }

        @Test
        @DisplayName("Counts the consecutive steps with nothing to show when collapsing them")
        void collapses() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("collapsed")
                    .options(PipelineOptions.builder().ticker(ticker).collapseSteps(true).build())
                    .step("a", value -> ticker.advanceMillis(1))
                    .step("b", value -> ticker.advanceMillis(1))
                    .step("c", value -> ticker.advanceMillis(1))
                    .check("d", value -> false, "nope")
                    .step("e", value -> {
                    })
                    .step("f", value -> {
                    })
                    .build();

            pipeline.evaluate("value");

            assertThat(logs.message("com.chavaillaz.pipeline.collapsed")).isEqualTo(
                    "collapsed rejected by d in 3.0 ms: ✔ 3 steps 3.0 ms, ✘ d <0.1 ms (nope), · 2 steps");
        }

        @Test
        @DisplayName("Counts together only the steps of one outcome, a step with something to show staying on its own")
        void collapsesPlainSteps() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("collapsed")
                    .options(PipelineOptions.builder().ticker(ticker).collapseSteps(true).build())
                    .step("a", value -> ticker.advanceMillis(1))
                    .step("b", value -> ticker.advanceMillis(1))
                    .step("c", value -> StepContext.current().attribute("customer", "C-42"))
                    .step("d", value -> ticker.advanceMillis(1))
                    .step("e", value -> ticker.advanceMillis(1))
                    .step("f", value -> {
                    })
                    .when(value -> false)
                    .step("g", value -> {
                    })
                    .when(value -> false)
                    .step("h", value -> ticker.advanceMillis(1))
                    .build();

            pipeline.run("value");

            assertThat(logs.message("com.chavaillaz.pipeline.collapsed")).isEqualTo("collapsed succeeded in 5.0 ms: "
                    + "✔ 2 steps 2.0 ms, ✔ c <0.1 ms (customer=C-42), ✔ 2 steps 2.0 ms, ○ 2 steps, ✔ h 1.0 ms");
        }

        @Test
        @DisplayName("Marks the steps with the symbols of the options")
        void symbols() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder().symbols(Symbols.ASCII).build());

            pipeline.evaluate("-5");

            assertThat(logs.message(LOGGER)).endsWith(
                    "+ parse 2.0 ms, x validate 0.1 ms (amount must be positive), . enrich, . persist");
        }

        @Test
        @DisplayName("Cuts a value longer than the options keep")
        void truncates() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder().maxValueLength(10).build());

            pipeline.evaluate("-5");

            assertThat(logs.message(LOGGER)).contains("(amount mus...)");
            assertThat(logs.fields(LOGGER)).containsEntry("pipeline.reason", "amount mus...");
        }

        @Test
        @DisplayName("Shows the notes of the steps once the run did not succeed")
        void showsNotes() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("noted")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .step("lookup", value -> StepContext.current().note("cache {}", value))
                    .check("validate", value -> !value.equals("miss"), "no")
                    .build();

            pipeline.evaluate("hit");
            pipeline.evaluate("miss");

            assertThat(logs.events("com.chavaillaz.pipeline.noted"))
                    .extracting(event -> event.getMessage().getFormattedMessage())
                    .containsExactly(
                            "noted succeeded in <0.1 ms: ✔ lookup <0.1 ms, ✔ validate <0.1 ms",
                            "noted rejected by validate in <0.1 ms: ✔ lookup <0.1 ms (cache miss), ✘ validate <0.1 ms (no)");
        }

        @Test
        @DisplayName("Shows the values and remarks of the run itself, and a reason it ended with outside of its steps")
        void showsRunDetails() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("outside")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .body((input, run) -> {
                        run.attribute("source", "queue").note("received {}", input);
                        run.step("first", () -> input);
                        throw new IllegalStateException("Between steps");
                    });

            pipeline.evaluate("value");

            assertThat(logs.message("com.chavaillaz.pipeline.outside")).isEqualTo("outside failed in <0.1 ms "
                    + "(IllegalStateException: Between steps; source=queue; received value): ✔ first <0.1 ms");
        }

        @Test
        @DisplayName("Shows the reason of a rejection thrown outside of the steps after them, next to the run or its step")
        void showsRejectionAfterSteps() {
            Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((amount, run) -> {
                        boolean positive = run.check("amount", () -> amount > 0, "amount must be positive");
                        boolean even = run.check("parity", () -> amount % 2 == 0, "amount must be even");
                        if (!positive || !even) {
                            throw new RejectedException("invalid order");
                        }
                        return amount;
                    });
            Pipeline<Integer, Integer> intake = Pipeline.<Integer>builder("order-intake")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .pipeline("validate", validation)
                    .build();

            validation.evaluate(-3);
            intake.evaluate(-3);

            assertThat(logs.message("com.chavaillaz.pipeline.order-validation")).isEqualTo("order-validation "
                    + "rejected by amount, parity in <0.1 ms (invalid order): ✘ amount <0.1 ms (amount must be "
                    + "positive), ✘ parity <0.1 ms (amount must be even)");
            assertThat(logs.message(LOGGER)).isEqualTo("order-intake rejected by validate/amount, validate/parity "
                    + "in <0.1 ms: ✘ validate <0.1 ms (invalid order) [✘ amount <0.1 ms (amount must be positive), "
                    + "✘ parity <0.1 ms (amount must be even)]");
        }

        @Test
        @DisplayName("Shows a reason once when a rejection thrown outside of the steps repeats the one of a step")
        void showsRepeatedReasonOnce() {
            Pipeline<String, String> shipping = Pipeline.<String>builder("shipping")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .body((order, run) -> {
                        try {
                            return run.step("reserve", () -> {
                                throw new RejectedException("out of stock");
                            });
                        } catch (RejectedException rejection) {
                            throw new RejectedException(rejection.reason());
                        }
                    });

            shipping.evaluate("ORD-1");

            assertThat(logs.message("com.chavaillaz.pipeline.shipping"))
                    .isEqualTo("shipping rejected by reserve in <0.1 ms: ✘ reserve <0.1 ms (out of stock)");
        }

        @Test
        @DisplayName("Shows the message of an exception wrapping the rejection of a step, unless it only repeats it")
        void showsWrappedRejection() {
            Pipeline<String, String> shipping = Pipeline.<String>builder("shipping")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((message, run) -> {
                        run.check("stock", () -> false, "out of stock");
                        try {
                            return run.step("reserve", () -> "reserved");
                        } catch (RejectedException rejection) {
                            throw message.isEmpty()
                                    ? new IllegalStateException(new ExecutionException(rejection))
                                    : new IllegalStateException(message, rejection);
                        }
                    });

            shipping.evaluate("not shipped");
            shipping.evaluate("");

            assertThat(logs.events("com.chavaillaz.pipeline.shipping"))
                    .allSatisfy(event -> assertThat(event.getLevel()).isEqualTo(Level.WARN))
                    .extracting(event -> event.getMessage().getFormattedMessage())
                    .containsExactly("shipping rejected by stock in <0.1 ms (not shipped): "
                            + "✘ stock <0.1 ms (out of stock), · reserve",
                            "shipping rejected by stock in <0.1 ms: ✘ stock <0.1 ms (out of stock), · reserve");
        }

        @Test
        @DisplayName("Shows once the reason of a step rejected with an exception whose message only repeats its cause")
        void showsRepeatedCauseOnce() {
            Pipeline<String, String> intake = Pipeline.<String>builder("intake")
                    .options(PipelineOptions.builder().ticker(ticker).rejectOn(UncheckedIOException.class).build())
                    .step("parse", value -> {
                        throw new UncheckedIOException(new IOException("bad amount"));
                    })
                    .build();

            intake.evaluate("value");

            assertThat(logs.message("com.chavaillaz.pipeline.intake")).isEqualTo(
                    "intake rejected by parse in <0.1 ms: ✘ parse <0.1 ms (java.io.IOException: bad amount)");
        }

        @Test
        @DisplayName("Shows the type of a rejection without a reason, thrown outside of the steps after them")
        void showsRejectionWithoutReason() {
            Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .onRejection(RejectionPolicy.CONTINUE)
                    .body((amount, run) -> {
                        run.check("amount", () -> amount > 0, "amount must be positive");
                        throw new RejectedException(new IllegalArgumentException().getMessage());
                    });

            validation.evaluate(-3);

            assertThat(logs.message("com.chavaillaz.pipeline.order-validation")).isEqualTo("order-validation "
                    + "rejected by amount in <0.1 ms (RejectedException): ✘ amount <0.1 ms (amount must be positive)");
        }

        @Test
        @DisplayName("Writes a value whose text cannot be given as the exception giving it failed with")
        void writesFailingValue() {
            Object failing = new Object() {
                @Override
                public String toString() {
                    throw new IllegalStateException("No text");
                }
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("failing-value")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .step("lookup", value -> StepContext.current().attribute("broken", failing))
                    .build();

            pipeline.run("value");

            assertThat(logs.message("com.chavaillaz.pipeline.failing-value"))
                    .contains("(broken=<IllegalStateException: No text>)");
        }

        @Test
        @DisplayName("Writes a value whose text overflows the stack, or is null, in its own place only")
        void writesEndlessValue() {
            Object missing = new Object() {
                @Override
                public String toString() {
                    return null;
                }
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("endless-value")
                    .options(PipelineOptions.builder().ticker(ticker).build())
                    .step("lookup", value -> StepContext.current()
                            .attribute("endless", new Endless())
                            .attribute("missing", missing)
                            .attribute("customer", "C-42"))
                    .build();

            assertThat(pipeline.run("value")).isEqualTo("value");

            assertThat(logs.message("com.chavaillaz.pipeline.endless-value"))
                    .contains("(endless=<StackOverflowError>, missing=null, customer=C-42)");
            assertThat(logs.fields("com.chavaillaz.pipeline.endless-value"))
                    .containsEntry("pipeline.endless", "<StackOverflowError>")
                    .containsEntry("pipeline.missing", "null");
        }

    }

    @Nested
    @DisplayName("Fields")
    class Fields {

        @Test
        @DisplayName("Puts the fields of the run in MDC for the summary event only")
        void putsFields() {
            intake(PipelineOptions.defaults()).evaluate("-5");

            assertThat(logs.fields(LOGGER))
                    .containsEntry("pipeline.name", "order-intake")
                    .containsEntry("pipeline.key", "ORD--5")
                    .containsEntry("pipeline.outcome", "REJECTED")
                    .containsEntry("pipeline.duration", "2")
                    .containsEntry("pipeline.step", "validate")
                    .containsEntry("pipeline.reason", "amount must be positive");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Puts the attributes of the steps in MDC, the fields of the run winning over the same name")
        void putsAttributes() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("attributes")
                    .options(PipelineOptions.builder().fieldPrefix("p_").build())
                    .step("lookup", value -> StepContext.current().attribute("customer", "C-42").attribute("outcome", "mine"))
                    .build();

            pipeline.run("value");

            assertThat(logs.fields("com.chavaillaz.pipeline.attributes"))
                    .containsEntry("p_customer", "C-42")
                    .containsEntry("p_outcome", "SUCCEEDED")
                    .doesNotContainKey("p_step")
                    .doesNotContainKey("p_reason");
        }

        @Test
        @DisplayName("Leaves out of MDC an attribute named as a field of the run, even when the run has no such field")
        void leavesOutRunFieldNames() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("attributes")
                    .step("lookup", value -> StepContext.current()
                            .attribute("customer", "C-42")
                            .attribute("key", "cache-7")
                            .attribute("step", "warmup")
                            .attribute("reason", "cache hit")
                            .attribute("slow", true))
                    .build();

            pipeline.run("value");

            assertThat(logs.fields("com.chavaillaz.pipeline.attributes"))
                    .containsEntry("pipeline.customer", "C-42")
                    .doesNotContainKeys("pipeline.key", "pipeline.step", "pipeline.reason", "pipeline.slow");
        }

        @Test
        @DisplayName("Puts the attributes of the run, of the runs nested in it and of their steps in MDC")
        void putsNestedAttributes() {
            Pipeline<Integer, Integer> validation = Pipeline.<Integer>builder("order-validation")
                    .body((amount, run) -> {
                        run.attribute("rules", 3);
                        return run.step("amount", () -> {
                            StepContext.current().attribute("limit", 100);
                            return amount;
                        });
                    });
            Pipeline<String, Integer> pipeline = Pipeline.<String>builder("nesting")
                    .body((input, run) -> {
                        run.attribute("source", "queue");
                        return run.pipeline("validate", validation, Integer.parseInt(input));
                    });

            pipeline.run("4");

            assertThat(logs.fields("com.chavaillaz.pipeline.nesting"))
                    .containsEntry("pipeline.source", "queue")
                    .containsEntry("pipeline.rules", "3")
                    .containsEntry("pipeline.limit", "100");
        }

        @Test
        @DisplayName("Puts the name, key and step in MDC while a step runs, for the lines it logs")
        void putsFieldsDuringStep() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("logging")
                    .key(value -> value)
                    .step("log", value -> LoggerFactory.getLogger("test.step").info("Working on {}", value))
                    .build();

            pipeline.run("K-1");

            assertThat(logs.fields("test.step"))
                    .containsEntry("pipeline.name", "logging")
                    .containsEntry("pipeline.key", "K-1")
                    .containsEntry("pipeline.step", "log");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Puts the key a body sets in MDC for the steps it runs after")
        void putsKeySetByBody() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("keyed")
                    .body((input, run) -> {
                        run.key("K-" + input);
                        run.step("log", () -> LoggerFactory.getLogger("test.step").info("Working on {}", input));
                        return input;
                    });

            pipeline.run("1");

            assertThat(logs.fields("test.step"))
                    .containsEntry("pipeline.key", "K-1")
                    .containsEntry("pipeline.step", "log");
            assertThat(MDC.getCopyOfContextMap()).isNullOrEmpty();
        }

        @Test
        @DisplayName("Leaves the key and the step of the run around out of the fields of a run within its step")
        void leavesOuterFieldsOut() {
            Pipeline<String, String> inner = Pipeline.<String>builder("inner")
                    .map("trim", String::trim)
                    .build();
            Pipeline<String, String> outer = Pipeline.<String>builder("outer")
                    .key(value -> "K-1")
                    .map("nested", inner::run)
                    .build();

            outer.run(" value ");

            assertThat(logs.fields("com.chavaillaz.pipeline.inner"))
                    .containsEntry("pipeline.name", "inner")
                    .doesNotContainKey("pipeline.key")
                    .doesNotContainKey("pipeline.step");
        }

        @Test
        @DisplayName("Leaves the step a reactive run ended within out of its fields")
        void leavesReactiveStepOut() {
            ReactorPipeline<String, String> pipeline = ReactorPipeline.<String>builder("reactive")
                    .map("upper", value -> value.toUpperCase(Locale.ROOT))
                    .build();

            pipeline.run("value").block();

            assertThat(logs.fields("com.chavaillaz.pipeline.reactive"))
                    .containsEntry("pipeline.outcome", "SUCCEEDED")
                    .doesNotContainKey("pipeline.step");
        }

    }

    @Nested
    @DisplayName("Writing")
    class Writing {

        @Test
        @DisplayName("Logs at the level the options give the outcome")
        void usesLevel() {
            intake(PipelineOptions.builder().level(Outcome.SUCCEEDED, org.slf4j.event.Level.DEBUG).build())
                    .run("1");

            assertThat(logs.single(LOGGER).getLevel()).isEqualTo(Level.DEBUG);
        }

        @Test
        @DisplayName("Logs a slow run at least at the level of slow runs, saying so in its summary and its fields")
        void logsSlowRun() {
            intake(PipelineOptions.builder().slowRun(Duration.ofMillis(40), org.slf4j.event.Level.WARN).build())
                    .run("4711");

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.WARN);
            assertThat(event.getMessage().getFormattedMessage())
                    .startsWith("order-intake [ORD-4711] succeeded in 47 ms, slower than 40 ms: ✔ parse 2.0 ms");
            assertThat(logs.fields(LOGGER)).containsEntry("pipeline.slow", "true");
        }

        @Test
        @DisplayName("Keeps the level of a slow run whose outcome has a higher one")
        void keepsHigherLevel() {
            Pipeline<String, Integer> pipeline = intake(PipelineOptions.builder()
                    .slowRun(Duration.ofMillis(1), org.slf4j.event.Level.WARN)
                    .build());

            assertThatThrownBy(() -> pipeline.run("abc")).isInstanceOf(NumberFormatException.class);

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.ERROR);
            assertThat(event.getMessage().getFormattedMessage())
                    .startsWith("order-intake [ORD-abc] failed at parse in 2.0 ms, slower than 1.0 ms: ⚠ parse");
        }

        @Test
        @DisplayName("Leaves a run taking no longer than the duration of slow runs as it is")
        void leavesFastRun() {
            intake(PipelineOptions.builder().slowRun(Duration.ofMillis(48), org.slf4j.event.Level.WARN).build())
                    .run("4711");

            LogEvent event = logs.single(LOGGER);
            assertThat(event.getLevel()).isEqualTo(Level.INFO);
            assertThat(event.getMessage().getFormattedMessage()).doesNotContain("slower");
            assertThat(logs.fields(LOGGER)).doesNotContainKey("pipeline.slow");
        }

        @Test
        @DisplayName("Formats nothing when the level of the summary is off")
        void formatsNothingWhenOff() {
            AtomicInteger formatted = new AtomicInteger();
            Object counted = new Object() {
                @Override
                public String toString() {
                    return "formatted " + formatted.incrementAndGet();
                }
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("quiet")
                    .step("count", value -> StepContext.current().attribute("counted", counted))
                    .build();
            Configurator.setLevel("com.chavaillaz.pipeline.quiet", Level.WARN);
            try {
                pipeline.run("value");
            } finally {
                Configurator.setLevel("com.chavaillaz.pipeline.quiet", Level.TRACE);
            }

            assertThat(logs.events("com.chavaillaz.pipeline.quiet")).isEmpty();
            assertThat(formatted).hasValue(0);
        }

        @Test
        @DisplayName("Logs through the logger given to the builder")
        void usesLogger() {
            Pipeline.<String>builder("custom")
                    .logger(LoggerFactory.getLogger("custom.logger"))
                    .build()
                    .run("value");

            assertThat(logs.message("custom.logger")).startsWith("custom succeeded in ");
        }

        @Test
        @DisplayName("Writes through the writer of the options rather than logging")
        void usesWriter() {
            StringBuilder written = new StringBuilder();
            Pipeline.<String>builder("written")
                    .options(PipelineOptions.builder().summaryWriter(report -> written.append(report.outcome())).build())
                    .build()
                    .run("value");

            assertThat(written).hasToString("SUCCEEDED");
            assertThat(logs.events("com.chavaillaz.pipeline.written")).isEmpty();
        }

        @Test
        @DisplayName("Gives a writer the text of the summary as the options lay it out")
        void rendersForWriter() {
            PipelineOptions display = PipelineOptions.builder().format(SummaryFormat.LIST).build();
            List<String> sent = new ArrayList<>();

            intake(PipelineOptions.builder().summaryWriter(report -> sent.add(report.summary(display))).build())
                    .evaluate("-5");

            assertThat(sent).containsExactly("""
                    order-intake [ORD--5] rejected by validate in 2.1 ms
                      ✔ parse 2.0 ms
                      ✘ validate 0.1 ms (amount must be positive)
                      · enrich
                      · persist""");
            assertThat(logs.events(LOGGER)).isEmpty();
        }

        @Test
        @DisplayName("Fails no run when its writer fails, logging why")
        void survivesWriter() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("broken")
                    .options(PipelineOptions.builder().summaryWriter(report -> {
                        throw new IllegalStateException("Writer down");
                    }).build())
                    .build();

            assertThat(pipeline.run("value")).isEqualTo("value");
            LogEvent warning = logs.single("com.chavaillaz.pipeline.internal.Guard");
            assertThat(warning.getLevel()).isEqualTo(Level.WARN);
            assertThat(warning.getMessage().getFormattedMessage())
                    .isEqualTo("Could not write the summary of a run of broken");
            assertThat(warning.getThrown()).hasMessage("Writer down");
        }

        @Test
        @DisplayName("Logs an exception and its causes as described when the message or the text of one cannot be read")
        void describesUnreadableException() {
            IllegalStateException textless = new IllegalStateException("No row") {
                @Override
                public String toString() {
                    throw new IllegalStateException("No text");
                }
            };
            IllegalStateException thrown = new IllegalStateException("Not saved", textless);
            IllegalStateException messageless = new IllegalStateException() {
                @Override
                public String getMessage() {
                    throw new IllegalStateException("No message");
                }

                @Override
                public String toString() {
                    return "Observer down";
                }
            };
            Pipeline<String, String> pipeline = Pipeline.<String>builder("unreadable")
                    .options(PipelineOptions.builder().observer(run -> {
                        throw messageless;
                    }).build())
                    .step("persist", value -> {
                        throw thrown;
                    })
                    .build();

            pipeline.evaluate("value");

            Throwable logged = logs.single("com.chavaillaz.pipeline.unreadable").getThrown();
            assertThat(logged.toString()).isEqualTo("java.lang.Throwable: IllegalStateException: Not saved");
            assertThat(logged.getStackTrace()).isEqualTo(thrown.getStackTrace());
            assertThat(logged.getCause()).hasMessage(textless.getClass().getName() + ": No row");
            assertThat(logs.single("com.chavaillaz.pipeline.internal.Guard").getThrown())
                    .hasMessage(messageless.getClass().getName());
        }

        @Test
        @DisplayName("Logs the summary as written, braces and backslashes included")
        void logsAsWritten() {
            Pipeline<String, String> pipeline = Pipeline.<String>builder("braces")
                    .step("read", value -> StepContext.current().attribute("payload", Map.of()))
                    .check("match", value -> false, "must match \\{}")
                    .build();

            RunReport report = pipeline.evaluate("value").report();

            assertThat(logs.message("com.chavaillaz.pipeline.braces"))
                    .isEqualTo(report.summary(PipelineOptions.defaults()))
                    .contains("payload={}", "must match \\{}");
        }

    }

}
