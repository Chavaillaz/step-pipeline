# Step Pipeline

![Quality Gate](https://github.com/chavaillaz/step-pipeline/actions/workflows/code-quality.yml/badge.svg)
![Dependency Check](https://github.com/chavaillaz/step-pipeline/actions/workflows/dependency-check.yml/badge.svg)
[![Maven Central](https://maven-badges.sml.io/sonatype-central/com.chavaillaz/step-pipeline/badge.svg?subject=Maven%20Central&color=blue)](https://maven-badges.sml.io/sonatype-central/com.chavaillaz/step-pipeline)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](https://opensource.org/licenses/Apache-2.0)

This library runs the steps of a process, such as the rules a message goes through, and logs one summary per run,
with a span per step. Where each step logs a line of its own, ten steps make ten documents in Elasticsearch or
OpenSearch for every message, while the summary makes one:

```text
INFO  order-intake [ORD-4711] succeeded in 47 ms
├─ ✔ parse     2.0 ms
├─ ✔ validate  0.1 ms
├─ ✔ enrich     31 ms  customer=C-42
└─ ✔ persist    14 ms
WARN  order-intake [ORD-4712] rejected by validate in 2.1 ms
├─ ✔ parse     2.0 ms
├─ ✘ validate  0.1 ms  amount must be positive
├─ · enrich
└─ · persist
```

Unless said otherwise, the samples on this page lay the summary out as a tree, `SummaryFormat.TREE`, to keep it
readable. By default, the summary takes a single line, see [The summary](#the-summary).

The same pipeline runs synchronous code, `CompletableFuture` stages, [Project Reactor](https://projectreactor.io)
and [SmallRye Mutiny](https://smallrye.io/smallrye-mutiny) chains, and gives its runs and steps spans and histograms
through [OpenTelemetry](https://opentelemetry.io) or observations of [Micrometer](https://micrometer.io). It leaves
out what decides the flow of the application: a step that fails is reported as it failed, and the application keeps
handling its exception as it did.

## Requirements

- **Java 21** or later
- **SLF4J 2**, which the summaries are logged through: Logback, Log4j2 through `log4j-slf4j2-impl`, or any other
  provider of SLF4J 2
- Only for the integrations an application uses, which it brings itself:
    - **Project Reactor 3.5** or later, for `ReactorPipeline`
    - **SmallRye Mutiny 2.0** or later, for `MutinyPipeline`
    - **OpenTelemetry API 1.32** or later, for `OpenTelemetryObserver`
    - **Micrometer Observation 1.11** or later, for `MicrometerObserver`

## Installation

The dependency is available in Maven Central (see badge for version):

```xml
<dependency>
    <groupId>com.chavaillaz</groupId>
    <artifactId>step-pipeline</artifactId>
</dependency>
```

Reactor, Mutiny, OpenTelemetry and Micrometer are optional dependencies of the library: an application already
depending on the ones it uses needs nothing more.

On the module path, the library is the module `com.chavaillaz.pipeline`, which requires SLF4J and JSpecify
transitively, and the integrations statically, so that an application needs none it does not use: its module
requires those it uses itself, such as `reactor.core`.

The API is annotated with [JSpecify](https://jspecify.dev): every package is `@NullMarked`, meaning every parameter,
return value and field is non-null unless explicitly marked `@Nullable`, so static analysis tools can catch
null-safety issues in the code using it at build time.

### Snapshots

Every push to `master` passing the code quality checks publishes its snapshot, under the version of its POM, to
[GitHub Packages](https://github.com/chavaillaz/step-pipeline/packages), for an application to try a change before
its release. Maven downloads the latest build of that version once it looks for a newer one: once a day, or at every
build run with `-U`. GitHub asks for a token to download from it, even for a public package: a personal access token
(classic) with the `read:packages` scope, which goes in the settings of Maven (`~/.m2/settings.xml`) under the
identifier of the repository the application declares:

```xml
<repository>
    <id>github-step-pipeline</id>
    <url>https://maven.pkg.github.com/chavaillaz/step-pipeline</url>
    <releases>
        <enabled>false</enabled>
    </releases>
</repository>
```

```xml
<server>
    <id>github-step-pipeline</id>
    <username>YOUR_GITHUB_USERNAME</username>
    <password>YOUR_TOKEN</password>
</server>
```

## Usage

### Declaring the steps

A pipeline has a name, which names its logger, its summary and its spans, and steps, run in the order they are
declared:

```java
Pipeline<OrderMessage, Order> intake = Pipeline.<OrderMessage>builder("order-intake")
        .options(options)                                   // shared settings, see below
        .key(OrderMessage::id)                              // identifies the run in the summary and the span
        .map("parse", parser::parse)                        // OrderMessage -> Order, given to the next steps
        .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
        .map("enrich", enricher::enrich)                    // Order -> Order
        .step("persist", repository::save)                  // acts on the order, which passes on unchanged
        .step("alert", alerts::largeOrder).when(Order::isLarge)   // skipped otherwise
        .build();
```

| Method                             | Step                                                                               |
|------------------------------------|------------------------------------------------------------------------------------|
| `map(name, function)`              | Produces the value the next steps are given                                        |
| `step(name, consumer)`             | Acts on the value, which passes on unchanged                                       |
| `rule(name, consumer)`             | Verifies the value, throwing a `RejectedException` to refuse it                    |
| `check(name, predicate, reason)`   | Verifies a condition, refusing the value with the reason given when it fails       |
| `rules(list, name, applier)`       | Declares a rule for each element of a list, such as the rule beans of an application |
| `parallel(executor, group)`        | Runs the steps of a group at once, see [Parallel steps](#parallel-steps)           |
| `pipeline(name, pipeline)`         | Runs another pipeline, whose value the next steps are given, see [Nested pipelines](#nested-pipelines) |
| `step(name, pipeline)`             | Runs another pipeline on the value, which passes on unchanged                      |
| `when(predicate)`                  | Skips the steps the previous call declared unless the condition holds              |

The rules of an application become steps of their own:

```java
Pipeline<Order, Order> validation = Pipeline.<Order>builder("order-validation")
        .rules(rules, OrderRule::name, OrderRule::apply)
        .build();
```

A pipeline is immutable, and safe to run from several threads at once: it is defined once, as a field or a bean, and
run for each input. Each call of a builder gives another builder, so that one kept aside is not changed by the
pipelines built from it.

### Recording the steps of existing code

Code that keeps its own flow, local variables passing from one step to the next, records its steps through the run
its body is given, rather than declaring them:

```java
Pipeline<OrderMessage, Order> intake = Pipeline.<OrderMessage>builder("order-intake")
        .key(OrderMessage::id)
        .body((message, run) -> {
            Order order = run.step("parse", () -> parser.parse(message));
            Customer customer = run.step("lookup", () -> customers.find(order.customerId()));
            run.check("credit", () -> customer.credit().covers(order.amount()), "credit limit exceeded");
            run.step("persist", () -> repository.save(order));
            return order;
        });
```

A step returns what its code returns and throws what its code throws, its exception type being the one of its code:
a step throwing no checked exception needs no handling. The summary of a body only lists the steps it called, where
the one of declared steps also names the steps a stopped run never reached.

### Running

`run` writes the summary, then returns the value the steps produced, or throws what the run ended with, so that the
error handling of the application stays as it is:

```java
@KafkaListener(topics = "orders")
void onOrder(OrderMessage message) {
    intake.run(message);
}
```

- The exception a step failed with comes out unchanged, a checked one being the cause of a `PipelineException`.
- A check that did not hold throws a `RejectedException` naming the run, its step and its reason, such as
  `order-intake [ORD-4712] rejected by validate: amount must be positive`, to mark as not retryable in the error
  handler of the application. So does a step throwing a `RejectedException` or a subclass of it, which is then its
  cause.

`evaluate` never throws for a step, and returns how the run ended, to decide what to do with its input:

```java
switch (intake.evaluate(message)) {
    case Succeeded<Order> succeeded -> acknowledge(succeeded.value());
    case Rejected<Order> rejected -> deadLetter(message, rejected.reason());   // a rule said no: no retry
    case Failed<Order> failed -> retryLater(message, failed.error());
}
```

`orElseThrow()` gives the value of a result that succeeded, or throws as `run` does otherwise. Every result carries the
`RunReport` of the run: its outcome, its duration, and each step with its outcome, start, duration, reason, attributes
and notes, which tests can assert on. `report.step(path)` finds a step by its path, as the summary names it, such as
`validate/amount` for a step of a nested run, and `decidingSteps()` gives the steps that decided how the run ended.

### Rejections

A rejection is an expected outcome, such as a rule the input breaks, rather than an error: a check that does not
hold, or a step throwing a `RejectedException`. An exception of the application can reject the input as well, such
as the one its validation throws, or one meeting a condition, such as the client errors of a service, whose type its
server errors share. `run` then rethrows it unchanged:

```java
PipelineOptions options = PipelineOptions.builder()
        .rejectOn(ValidationException.class)
        .rejectOn(error -> error instanceof WebClientResponseException response
                && response.getStatusCode().is4xxClientError())
        .build();
```

By default, the first rejection ends the run. A pipeline made to report every rule its input breaks continues after
a rejection instead:

```java
Pipeline<Order, Order> validation = Pipeline.<Order>builder("order-validation")
        .onRejection(RejectionPolicy.CONTINUE)
        .rules(rules, OrderRule::name, OrderRule::apply)
        .build();
```

With `CONTINUE`, the rules following a rejection still run, and the run ends at the first step after them that is
not a rule: a step changing the value or acting on it never runs on an input a rule refused. In a body, a check
returns `false` and a rule records its rejection rather than throwing it, while a step called after a rejection
throws one. A rule calling such a step is rejected with the reason `rejected`, and the step is shown as not run.

```text
WARN  order-validation rejected by amount, currency in 0.3 ms
├─ ✘ amount    0.1 ms  amount must be positive
├─ ✘ currency  0.1 ms  unknown currency
└─ ✔ country   0.1 ms
```

Whatever the policy, a body catching the rejection of a step goes on, but the run still ends rejected by that step.
So does a run whose body throws an exception wrapping that rejection: `run` then throws it unchanged, or as the cause of
a `RejectedException` when it is checked, such as the `ExecutionException` of a step run on another thread. A
[nested](#nested-pipelines) run fails its step with that exception instead.

### What a step says

A step says more than whether it worked through the context of the step running, without logging a line of its own:

```java
.map("enrich", order -> {
    Customer customer = customers.find(order.customerId());
    StepContext.current()
            .attribute("customer", customer.id())          // in the summary, its fields and the span
            .note("tier {} read from cache", customer.tier());   // only shown when the run did not succeed
    return order.with(customer);
})
```

- **Attributes** are shown next to the step in the summary, written as fields of the summary event, and added to the
  span of the step. A `null` value is written `null`, and left out of spans and observations. On spans, an attribute
  named like a value of the library, such as `pipeline.outcome`, overrides it.
- **Notes** are the breadcrumbs a step would otherwise log for troubleshooting: kept with the step, they are only
  formatted and shown in the summary of a run that did not succeed, at no cost when it succeeds. An exception given
  last, as to a log line, is described after the message: `cache unavailable: IOException: Connection refused`.
- **Values are not copied**, in attributes as in notes: they are turned into text when the run ends, for the summary,
  and those of attributes also when the step ends, for its span. Pass a copy or the text of one that changes meanwhile,
  such as a list that a later step empties.

`StepContext.current()` gives the step running on the thread, so that a service a step calls reaches it too. In a
body, `run.attribute(...)` and `run.note(...)` record on the step running, or on the run outside of a step.

While a synchronous step runs, MDC holds `pipeline.name`, `pipeline.key` and `pipeline.step`, so that the lines its
code still logs are tied to its run.

### Parallel steps

Steps not depending on each other, such as calls to other services, run at once in a group on an executor, which
takes as long as its slowest step rather than the sum of them:

```java
ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();   // shared, closed with the application

Pipeline<OrderMessage, Order> checkout = Pipeline.<OrderMessage>builder("checkout")
        .key(OrderMessage::id)
        .map("parse", parser::parse)
        .parallel(executor, group -> group
                .check("stock", inventory::hasStock, "out of stock")             // 120 ms
                .check("fraud", fraud::accepts, "suspected fraud")               // 300 ms
                .check("credit", credit::covers, "credit limit exceeded"))       // 80 ms
        .step("persist", repository::save)
        .build();
```

```text
INFO  checkout [ORD-4711] succeeded in 316 ms
├─ ✔ parse    2.0 ms
├─ ✔ stock    120 ms
├─ ✔ fraud    300 ms
├─ ✔ credit    80 ms
└─ ✔ persist   14 ms
```

- **Each step is given the value**, which passes on unchanged once all of them ended: the steps of a group must not
  depend on each other, and the value has to be safe to read from several threads.
- **The summary lists them in the order declared**, each timed once the conditions of the group are tested, its wait
  for a thread of the executor included.
- **A step sees on its thread what it would see on the thread of the run**: itself through `StepContext.current()`,
  its span or observation, child of the run, and the MDC of the thread of the run with its own `pipeline.step`.
- **A step failing or rejecting the value lets the others end**: the run then fails with the first failure in their
  order, or else stops as the rejection policy has it, reporting every rejection of the group. A step runs whatever
  the others give, so a check guarding an action goes before the group rather than in it.
- **`when(...)`** conditions the step before it in a group, and the whole group after `parallel(...)`, verified on the
  thread of the run before any step of the group starts. The condition of the group is tested for each of its steps,
  once the condition of the step holds.
- **Interrupted while it waits**, the thread of the run cancels the steps still running, interrupting them, and the
  run fails with the `InterruptedException`.
- **`parallel(executor, timeout, group)` gives the group a deadline**, counted once its conditions are tested: the
  steps still running when it passes fail with a `TimeoutException` and are interrupted, the run not waiting for them
  to stop. Those still waiting for a thread fail the same way and never start, and a pipeline nested in a late step
  starts no other step.
- **The executor runs every step it accepts**, as the run waits for all of them: a step it refuses, such as when shut
  down, fails, while one it dropped silently would never end without a deadline.
- **A bounded executor can run out of threads** when a step of a group waits for another group on that executor,
  such as the group of a nested pipeline: the outer steps hold the threads the inner ones wait for, and the run never
  ends without a deadline. An executor starting a virtual thread per task has no such limit.

Reactor, Mutiny and `CompletableFuture` pipelines run steps at once in their body instead, such as with `Mono.zip` or
`thenCombine`. A blocking body does so by calling `run.step(...)` from the tasks of an executor and waiting for them,
which also gives it their values.

### Nested pipelines

A pipeline runs another as one of its steps, such as rules several pipelines share, and writes one summary for both,
the steps of the nested run within its step:

```java
Pipeline<OrderMessage, Order> intake = Pipeline.<OrderMessage>builder("order-intake")
        .key(OrderMessage::id)
        .map("parse", parser::parse)
        .pipeline("validate", validation)                   // the order-validation pipeline above
        .step("persist", repository::save)
        .build();
```

```text
WARN  order-intake [ORD-4712] rejected by validate/amount in 2.4 ms
├─ ✔ parse        2.0 ms
├─ ✘ validate     0.3 ms
│  ├─ ✔ currency  0.1 ms
│  └─ ✘ amount    0.1 ms  amount must be positive
└─ · persist
```

- **The nested run gives the next steps its value**, and writes no summary of its own: its report is the `nested()`
  of the `StepResult` of its step. The summary shows its steps under the step, or in brackets after it on one line.
- **Its rejection rejects the step** with its reasons, and stops the run. Its failure fails the step, or rejects it when
  the outer run takes its exception as a rejection, the run then ending with that exception as its own.
- **It runs with its own options**, such as its observers and the exceptions it takes as rejections, the summary
  being written as the options of the outer run have it.
- **Its steps carry their path** in the field `pipeline.step` of MDC, such as `validate/amount`, along with the name
  and key of the outer run, as do the headline and the fields of the summary.
- **Its span is a child of its step**, and the spans of its steps children of its own.

Declared through `step(name, pipeline)`, the nested run leaves the value unchanged, so that `when(...)` can skip it:

```java
        .step("screen", fraudScreening).when(Order::isLarge)   // its value dropped, skipped for small orders
```

A body runs one through `run.pipeline(name, pipeline, input)`, and a group of parallel steps through
`step(name, pipeline)`. Reactor, Mutiny and `CompletableFuture` pipelines nest one of their own kind through
`pipeline(name, pipeline)`, `step(name, pipeline)` and `run.pipeline(name, pipeline, input)` as well, the nested run
being cancelled with its step. Calling `run` or `evaluate` of another pipeline within a step does not nest it: that
run writes a summary of its own.

### The summary

By default, the summary takes a single line, which a search engine shows as one value. The steps of a nested run are
written within brackets after their step:

```text
WARN  order-intake [ORD-4712] rejected by validate/amount in 2.4 ms: ✔ parse 2.0 ms, ✘ validate 0.3 ms [✔ currency 0.1 ms, ✘ amount 0.1 ms (amount must be positive)], · persist
```

Each step is marked by how it ended: ✔ succeeded, ✘ rejected, ⚠ failed, ○ skipped, · not run, ⊘ cancelled.

```text
INFO  order-intake [ORD-4711] succeeded in 47 ms
├─ ✔ parse     2.0 ms
├─ ✔ validate  0.1 ms
├─ ✔ enrich     31 ms  customer=C-42
└─ ✔ persist    14 ms
WARN  order-intake [ORD-4712] rejected by validate in 2.1 ms
├─ ✔ parse     2.0 ms
├─ ✘ validate  0.1 ms  amount must be positive
├─ · enrich
└─ · persist
ERROR order-intake [ORD-4713] failed at enrich in 5.01 s
├─ ✔ parse     2.0 ms
├─ ✔ validate  0.1 ms
├─ ⚠ enrich    5.01 s  SocketTimeoutException: Read timed out
└─ · persist
java.net.SocketTimeoutException: Read timed out
    at ...
```

- **The level follows the outcome**: `INFO` when the run succeeded, `WARN` when it was rejected or cancelled,
  `ERROR` when it failed. A failure carries its exception, whose stack trace lands in the same event, while a
  rejection carries none. A body failing with an exception that wraps the one a step failed with fails at that step:
  the summary shows the exception of the step, while `pipeline.reason` and the stack trace show the wrapping one.
- **A slow run**, taking longer than the duration given to `slowRun(...)` of the options, says so after its duration,
  and is logged at least at the level given with it, so that a run succeeding in 3 s rather than 50 ms is noticed
  without a dashboard: `order-intake [ORD-4714] succeeded in 3.12 s, slower than 1.00 s`. Durations are
  rounded, so a run just longer than the duration given may read `succeeded in 1.00 s, slower than 1.00 s`.
- **The logger** is `com.chavaillaz.pipeline.` followed by the name of the pipeline, so that each pipeline can be
  tuned in the configuration of the logging, or the one given to `logger(...)` of the builder.
- **A value spanning lines**, such as the message of some exceptions, or a key or a step named after the input, is
  written on one line, its line breaks escaped as `\n`, so that it can neither break the summary nor forge a line of
  the log. The fields keep it as it is.
- **Nothing is formatted** when the level of the summary is off.

The summary event carries the fields of the run in MDC, for that event only, which an appender writing JSON, or the
[Elasticsearch](https://github.com/chavaillaz/elasticsearch-log4j-appender) and
[OpenSearch](https://github.com/chavaillaz/opensearch-log4j-appender) appenders, turn into fields of the document:

| Field                  | Value                                                                               |
|------------------------|-------------------------------------------------------------------------------------|
| `pipeline.name`        | The name of the pipeline                                                            |
| `pipeline.key`         | What identifies the run, when known                                                 |
| `pipeline.outcome`     | `SUCCEEDED`, `REJECTED`, `FAILED` or `CANCELLED`                                    |
| `pipeline.duration`    | The duration of the run, in milliseconds                                           |
| `pipeline.slow`        | `true` when the run took longer than the duration given to `slowRun(...)`           |
| `pipeline.step`        | The steps that rejected the run, or the one it failed or was cancelled at, `validate/amount` when nested |
| `pipeline.reason`      | Why the run was rejected or failed                                                  |
| `pipeline.<attribute>` | Each attribute the run and its steps recorded, unless named as a field above        |

MDC holds text only: the index template of the logs maps `pipeline.duration` as a number for queries such as the
runs taking longer than a second.

The options shared by the pipelines set how their summaries are written:

```java
PipelineOptions options = PipelineOptions.builder()
        .level(Outcome.SUCCEEDED, Level.DEBUG)          // keeps only the problems in production
        .slowRun(Duration.ofSeconds(1), Level.WARN)     // a run longer than a second is logged at WARN at least
        .format(SummaryFormat.TABLE)                    // a line per step in columns, LIST without them
        .collapseSteps(true)                            // "✔ 38 steps 12 ms" rather than each of them
        .symbols(Symbols.ASCII)                         // + x ! - . / for a log pipeline that mangles Unicode
        .fieldPrefix("pipeline.")                       // the prefix of the fields, empty for none
        .maxValueLength(256)                            // the length beyond which a value is cut short
        .build();
```

```text
WARN  order-validation rejected by iban in 9.0 ms
  ✔ 21 steps   9.0 ms
  ✘ iban      <0.1 ms  checksum mismatch
  · 16 steps
```

`SummaryFormat.LIST` writes each step on a line of its own without columns, such as
`✘ iban <0.1 ms (checksum mismatch)`, which reads the same in a proportional font, where those of a table no longer
line up. A table lines up its columns by counting characters: a step name holding wide ones, such as Chinese
characters, shifts the columns of its line.

`SummaryFormat.TREE`, which the samples on this page use, adds to a table the lines of a tree, joining the steps of a
nested run to their step as in [Nested pipelines](#nested-pipelines). They are drawn in ASCII, `|--` and `` `-- ``,
when every symbol is, such as with `Symbols.ASCII`.

`SummaryFormat.TIMELINE` adds to a tree a bar showing when each step ran, the run spanning 20 characters. Its bars are
drawn in ASCII, `#`, when the lines of its tree are. The bars of the steps of a [group](#parallel-steps) overlap, as
they run at once:

```text
INFO  checkout [ORD-4711] succeeded in 316 ms
├─ ✔ parse    2.0 ms  ▏
├─ ✔ stock    120 ms  ███████▊
├─ ✔ fraud    300 ms  ███████████████████▏
├─ ✔ credit    80 ms  █████▎
└─ ✔ persist   14 ms                     █
```

`options.toBuilder()` starts new options from shared ones, such as for a pipeline whose summaries take other levels.

A `SummaryWriter` given to `summaryWriter(...)` replaces the summary logged, such as to send the `RunReport` of each
run elsewhere, `summary(options)` giving its text as laid out by the options given:

```java
PipelineOptions display = PipelineOptions.builder().format(SummaryFormat.LIST).build();
PipelineOptions options = PipelineOptions.builder()
        .summaryWriter(report -> auditTopic.send(report.key(), report.summary(display)))
        .build();
```

### Reactor

`ReactorPipeline` declares steps returning a `Mono`, and runs them at each subscription:

```java
ReactorPipeline<OrderMessage, Order> intake = ReactorPipeline.<OrderMessage>builder("order-intake")
        .key(OrderMessage::id)
        .map("parse", parser::parse)                        // synchronous
        .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
        .flatMap("enrich", enricher::enrich)                // Order -> Mono<Order>
        .step("persist", repository::save)                  // Order -> Publisher<?>, awaited, the order passing on
        .build();
```

A body records the steps of an existing chain with the operator `run.step(name)`:

```java
ReactorPipeline<OrderMessage, Order> intake = ReactorPipeline.<OrderMessage>builder("order-intake")
        .body((message, run) -> parser.parse(message).transform(run.step("parse"))
                .flatMap(order -> customers.find(order.customerId()).transform(run.step("lookup"))
                        .flatMap(customer -> pricing.price(order, customer).transform(run.step("price"))))
                .flatMap(order -> repository.save(order).transform(run.step("persist"))));
```

`run` fails as the run ended, with the exception of the step unchanged, and `evaluate` never fails for a step, so
that a stream of messages goes on after one is rejected:

```java
receiver.receive()
        .concatMap(record -> intake.evaluate(record.value())
                .doOnNext(result -> record.receiverOffset().acknowledge()))
        .subscribe();
```

- Each subscription is a run, and nothing runs before it.
- A step is timed from its subscription until it completes, fails or is cancelled. A retry subscribing to it again
  records it again.
- A run cancelled while running, such as by a `timeout` downstream or a shutdown, still writes its summary, the run
  and the step running being cancelled. No declared step starts then, even one reached by a value still on its way. A
  step a body subscribes then, such as one compensating the cancellation, still runs, missing from the summary.
- A cancellation racing the end of the run can find its result on the way, which Reactor drops: a value through the
  hook `onNextDropped`, logged at `DEBUG` by default, and an error of `run`, such as the `CancellationException` of a
  cancelled run, through `onErrorDropped`, logged at `ERROR` by default as `Operator called default onErrorDropped`.
  The summary is written all the same.
- A step producing the value of the next ones fails when it completes empty, or produces `null`, the next steps
  having no value to be given. A body completing empty, as a `Mono<Void>` does, succeeds without value.
- The run and the observations of its steps travel in the context of the subscription, never in a thread-local
  variable from one thread to the next, and steps running at once, such as in a `Mono.zip`, are recorded alike.
- A step is the one `StepContext.current()` gives while its function is called and its publisher subscribed or
  requested. The operators after it run outside of it, even when its publisher emits at once, and the callbacks of
  the publisher take the context the function captured:

```java
.flatMap("lookup", order -> {
    StepContext step = StepContext.current();
    return customers.find(order.customerId()).doOnNext(customer -> step.attribute("customer", customer.id()));
})
```

### Mutiny

`MutinyPipeline` does the same with steps returning a `Uni`, its body recording the steps of a chain with the
operator `run.step(name)` given to `plug`:

```java
MutinyPipeline<OrderMessage, Order> intake = MutinyPipeline.<OrderMessage>builder("order-intake")
        .key(OrderMessage::id)
        .map("parse", parser::parse)
        .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
        .flatMap("enrich", enricher::enrich)                // Order -> Uni<Order>
        .step("persist", repository::persist)               // Order -> Uni<?>, awaited, the order passing on
        .build();

@Incoming("orders")
Uni<Void> onOrder(OrderMessage message) {
    return intake.run(message).replaceWithVoid();
}
```

A `Uni` emits an item even when it is `null`, as a `Uni<Void>` does: a step producing the value of the next ones gives
them `null`, where an empty `Mono` fails its step in a `ReactorPipeline`.

A cancellation racing the end of a step can leave Mutiny an exception it can no longer pass on, such as the failure of
that step, or the refusal of the next one to start. Mutiny prints it to the standard error, under
`Mutiny had to drop the following exception`, unless `Infrastructure.setDroppedExceptionHandler(...)` sets a handler.
The summary is written all the same.

### CompletableFuture

`FuturePipeline` does the same with steps returning a `CompletionStage`, such as the `CompletableFuture` of an
asynchronous client, with no other library, and starts a run as soon as `run` or `evaluate` is called:

```java
FuturePipeline<OrderMessage, Order> intake = FuturePipeline.<OrderMessage>builder("order-intake")
        .key(OrderMessage::id)
        .map("parse", parser::parse)
        .check("validate", order -> order.amount().signum() > 0, "amount must be positive")
        .flatMap("enrich", enricher::enrich)                // Order -> CompletionStage<Order>
        .step("persist", repository::save)                  // Order -> CompletionStage<?>, awaited, the order passing on
        .build();

CompletableFuture<Order> order = intake.run(message);
```

A body records a step by calling the code starting its stage, through `run.step(name, code)`, and steps started at
once run at the same time, each with its own duration:

```java
FuturePipeline<OrderMessage, Order> intake = FuturePipeline.<OrderMessage>builder("order-intake")
        .body((message, run) -> run.step("reserve", () -> inventory.reserve(message))
                .thenCombine(run.step("score", () -> fraud.score(message)), Order::new)
                .thenCompose(order -> run.step("price", () -> pricing.price(order))));
```

- A step runs on the thread completing the one before, the first one on the thread calling `run`: a step to run on
  another thread starts its stage there, such as with `CompletableFuture.supplyAsync(supplier, executor)`.
- By default, the rejection of a check or of a rule in a body only stops what is chained to its future, such as
  `run.check(...).thenCompose(holds -> run.step("persist", ...))`: a step started beside it still runs.
- The future of a run completed from outside, such as cancelled or timed out by `orTimeout`, cancels the run: its
  summary is written, the step running is cancelled, and no other step starts. The stage of that step is left
  running, as other code may wait for it. In a body, the future of a step completed that way cancels the step, along
  with the run nested in it.
- Every exception fails its step, even an error the JVM cannot recover from, as a `CompletableFuture` does. A step
  whose stage fails with a `CompletionException`, as a dependent stage does, is recorded with the exception it wraps,
  which the run fails with.
- A step is the one `StepContext.current()` gives while its code is called, not in the callbacks of its stage, which
  take the context the code captured.

### Tracing and metrics

An observer given to the options watches every run:

```java
PipelineOptions options = PipelineOptions.builder()
        .observer(OpenTelemetryObserver.of(openTelemetry))
        .build();
```

```text
process orders                    the consumer span of the instrumentation of the application
└─ order-intake                   pipeline.key=ORD-4711, pipeline.outcome=succeeded
   ├─ parse
   ├─ validate
   ├─ enrich                      customer=C-42
   │  └─ GET /customers/C-42      the span of the HTTP client, a child of the step
   └─ persist
```

`OpenTelemetryObserver` gives each run a span, child of the span current when it starts, and each step a span, child
of the one of its run, both named after what they run:

- The spans carry `pipeline.name`, `pipeline.key`, `pipeline.step`, `pipeline.outcome`, and the attributes the steps
  recorded.
- A failure records its exception and sets the status of the span to error. A rejection adds the event
  `pipeline.rejected` with its reason, and leaves the status unset, so that the error rate of the traces does not
  count the expected rejections. A body rejecting the run outside of its steps adds no event: the span of the run
  shows it in `pipeline.outcome` and `pipeline.reason`.
- The summary is logged within the span of its run: the `trace_id` the instrumentation of the application puts in
  MDC links it to its trace.
- The histograms `pipeline.run.duration` and `pipeline.step.duration`, in seconds, by `pipeline.name`,
  `pipeline.step` and `pipeline.outcome`, give the rejection rate of each rule and the time each step takes on
  dashboards, rather than counting lines of logs. Their exemplars link to the span of the run or step they measure.
- `OpenTelemetryObserver.builder(openTelemetry).stepSpans(false)` records the steps as events of the span of their
  run, with their attributes, when the volume of the traces matters as much as the one of the logs, and
  `metrics(false)` leaves the histograms out. Without step spans, a rejected step gives an event named after it
  rather than `pipeline.rejected`, and only the exception the run fails with is recorded.
- A synchronous step is current while it runs, so that the instrumentation of the calls it makes gives them spans
  children of its own. In a Reactor pipeline, the span of a step is written into the context of its subscription for
  the [Reactor instrumentation](https://github.com/open-telemetry/opentelemetry-java-instrumentation/tree/main/instrumentation/reactor)
  of OpenTelemetry, when the application has it, under the Java agent as without it. Without step spans, those calls
  are children of the span of the run instead. The span of a run takes for parent the one current on the thread
  subscribing to it, not one found only in the context of the subscription.

`MicrometerObserver` gives each run the observation `pipeline.run`, and each step the observation `pipeline.step`,
child of the one of its run, for the handlers of the application, such as its timers and its tracing bridge:

```java
PipelineOptions options = PipelineOptions.builder()
        .observer(MicrometerObserver.of(observationRegistry))
        .build();
```

- The observations are named after what they run, with the low cardinality values `pipeline.name`,
  `pipeline.step` and `pipeline.outcome`, the key and the attributes being high cardinality ones.
- A failure is the error of its observation, and a rejection the event `rejected`, which the meter handler counts as
  `pipeline.step.rejected`.
- `MicrometerObserver.builder(observationRegistry).stepObservations(false)` observes the runs only, leaving out the
  observation of each step, whose calls are then made within the one of the run. An `ObservationPredicate` of the
  registry refusing `pipeline.step` does the same.
- In a Reactor pipeline, the observation of a step is written into the context of its subscription, where the
  automatic context propagation of Reactor (`Hooks.enableAutomaticContextPropagation()`, which Spring Boot turns on
  with `spring.reactor.context-propagation=auto`) makes it current for the calls of the step.

An observer of its own implements `PipelineObserver`, which is given each run as it starts, and the observation it
returns its steps and its end. One only taking the report of each run is a lambda, which leaves the summary logged
where a `SummaryWriter` replaces it:

```java
PipelineOptions options = PipelineOptions.builder()
        .observer(run -> report -> auditTopic.send(report.key(), report.outcome()))
        .build();
```

### Testing

A `RecordingWriter` keeps the report of each run in place of its summary, for a test to assert on what the runs
did, and `ticker(...)` takes a source of time the test moves itself, for durations known in advance:

```java
RecordingWriter writer = new RecordingWriter();
Pipeline<String, Order> intake = OrderIntake.pipeline(PipelineOptions.builder().summaryWriter(writer).build());

intake.evaluate("{\"amount\": -5}");

RunReport report = writer.single();
assertThat(report.outcome()).isEqualTo(Outcome.REJECTED);
assertThat(report.step("validate/amount").map(StepResult::reason)).hasValue("amount must be positive");
```

`single()` fails with the summaries of the runs when none or several ended, and `clear()` forgets the reports kept,
for a writer shared by several tests.

### Guarantees

- The code behaves as it does without the library: values and exceptions pass through, a checked exception thrown
  by `run` excepted.
- A failure of the summary or of an observer never fails a run: the exception is logged at `WARN` by the logger
  `com.chavaillaz.pipeline.internal.Guard`, and the run ends as it would have.
- A value whose `toString()` fails, even by overflowing the stack, costs its own place only, where it is written as the
  exception it failed with, such as `<IllegalStateException: No text>`, or as `[FAILED toString()]` by SLF4J within a
  note. A key failing so is left out, and an exception failing to give its message is described by its type.
- A run writes one summary, whatever the way it ends, and a step ends once: a step completed and then cancelled stays
  completed.

## Contributing

A feature request or a bug report is welcome as an issue, and a change as a pull request from a fork.

The build needs **JDK 21 or later** and Maven 3.9 or later, and says so on an older one. Everything it checks runs
with:

```shell
mvn verify
```

A change is ready once that passes, which takes:

- **Tests covering it.** They assert with [AssertJ](https://assertj.github.io/doc/), and each is named by a
  sentence saying what the library does (its `@DisplayName`). A test still running after a minute fails.
- **Imports in order**, which Checkstyle verifies (see [checkstyle.xml](checkstyle.xml)): the static ones,
  then those of `java`, `javax` and `jakarta`, then those of third parties, then those of `com.chavaillaz`,
  each group sorted alphabetically and separated from the next by a blank line, with no star import and none
  left unused.
- **No compiler warning.** Every check of the compiler is on (`-Xlint:all`), and a warning fails the build,
  on JDK 21 as on any later one, whose compiler adds checks of its own.
- **Dependency versions converging.** Two dependencies asking for different versions of a third one, the test
  ones included, fail the build, rather than Maven taking whichever it reaches first: the version is then managed
  in the POM, the newest one asked for unless something rules it out.

Every pull request, and every push to `master`, is built that way on Java 21 and on the latest long-term support
version, with the coverage of the tests measured, and failing once they cover less than 80% of the lines or of the
branches of the library: `mvn clean -Pcoverage verify` writes the same report to `target/site/jacoco`, the `clean`
keeping the data of an earlier build out of it. One more build runs the tests on the oldest versions of Reactor,
Mutiny, OpenTelemetry and Micrometer this page names, with the library compiled as it is released, which
`mvn compile` followed by this command does too:

```shell
mvn verify -Dmaven.main.skip -Denforcer.skip -Dreactor.version=2022.0.22 -Dmutiny.version=2.0.0 -Dopentelemetry.version=1.32.0 -Dopentelemetry-reactor.version=1.32.0-alpha -Dmicrometer.version=1.11.12
```

Mutation testing tells how much of what the tests run they check: `mvn -Pmutation test` has [PIT](https://pitest.org)
alter the compiled classes one change at a time, a condition negated or a value returned replaced for instance, and run
the tests covering each change, one of which should fail. The build fails once the tests catch less than 80% of the
changes, 96% of them being caught today. The report, in `target/pit-reports`, lists the changes no test caught, either
worth a test or making no difference a test could see. A run takes about five minutes, three with `-Dpit.threads=4`,
which tries four changes at once rather than two, and `-DtargetClasses=com.chavaillaz.pipeline.internal.Durations`
limits it to one class. A [workflow](.github/workflows/mutation-testing.yml) runs it every Monday, and on demand,
keeping the report of each run.

### Releasing

A release is made by the maintainer, from a clean working tree of `master` as it is on GitHub, or of the branch
of an earlier version (such as `1.0.x`): `sh release.sh` asks for the version, offering the one the POM builds
and asking twice for any other, sets it in the POM, and pushes that commit as a tag of the same name. If
anything stops it before that push, the branch and the tags stay as they were. `master` moves to the next minor
version, such as `1.1.0-SNAPSHOT` after `1.0.0`, and the branch of an earlier version to the next patch, such as
`1.0.2-SNAPSHOT` after `1.0.1`, unless it builds a later one already, in a commit of its own to push before the
next release: Maven sorts the snapshot of a version before its release.
Publishing a GitHub release for that tag then starts the [workflow](.github/workflows/maven-publish.yml)
building, signing and publishing the artifacts to Maven Central, and publishing the JAR to GitHub Packages. The
same workflow publishes the snapshot of `master` to GitHub Packages once the code quality checks pass on a push,
and can be run by hand on a branch to publish the snapshot of that branch.

## License

This project is under Apache 2.0 License.
