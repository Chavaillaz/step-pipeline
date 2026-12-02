/**
 * Pipelines running the steps of a process on an input, such as the rules a message goes through, and writing one
 * summary per run rather than a line per step, with a span per step.
 * <ul>
 *     <li>{@link com.chavaillaz.pipeline}: the synchronous pipeline, its results and its settings</li>
 *     <li>{@link com.chavaillaz.pipeline.reactor}: the pipeline whose steps return a Mono of Project Reactor</li>
 *     <li>{@link com.chavaillaz.pipeline.mutiny}: the pipeline whose steps return a Uni of SmallRye Mutiny</li>
 *     <li>{@link com.chavaillaz.pipeline.summary}: how the summary is laid out, and the writer replacing it</li>
 *     <li>{@link com.chavaillaz.pipeline.observer}: what an observer of the runs implements</li>
 *     <li>{@link com.chavaillaz.pipeline.opentelemetry}: the observer giving spans and histograms through
 *     OpenTelemetry</li>
 * </ul>
 * Reactor, Mutiny and OpenTelemetry are optional, the application bringing the ones it uses: they are required
 * statically, and transitively, the API exposing their types. Reactor, its Reactive Streams and OpenTelemetry declare
 * no module, only the names of their automatic modules: the warnings of javac against requiring such modules,
 * transitively too, are suppressed, these libraries offering no other module to require.
 */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module com.chavaillaz.pipeline {

    requires transitive org.jspecify;
    requires transitive org.slf4j;

    requires static transitive io.opentelemetry.api;
    requires static transitive io.opentelemetry.context;
    requires static transitive io.smallrye.mutiny;
    requires static transitive org.reactivestreams;
    requires static transitive reactor.core;

    exports com.chavaillaz.pipeline;
    exports com.chavaillaz.pipeline.mutiny;
    exports com.chavaillaz.pipeline.observer;
    exports com.chavaillaz.pipeline.opentelemetry;
    exports com.chavaillaz.pipeline.reactor;
    exports com.chavaillaz.pipeline.summary;

}
