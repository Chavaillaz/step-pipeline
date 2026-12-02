/**
 * Pipelines running the steps of a process on an input, such as the rules a message goes through, and writing one
 * summary per run rather than a line per step.
 * <ul>
 *     <li>{@link com.chavaillaz.pipeline}: the synchronous pipeline, its results and its settings</li>
 *     <li>{@link com.chavaillaz.pipeline.reactor}: the pipeline whose steps return a Mono of Project Reactor</li>
 *     <li>{@link com.chavaillaz.pipeline.summary}: how the summary is laid out, and the writer replacing it</li>
 *     <li>{@link com.chavaillaz.pipeline.observer}: what an observer of the runs implements</li>
 * </ul>
 * Reactor is optional, the application bringing it: it is required statically, and transitively, the API exposing its
 * types. Reactor, its Reactive Streams declare no module, only the names of their automatic modules: the warnings of
 * javac against requiring such modules, transitively too, are suppressed, these libraries offering no other module to
 * require.
 */
@SuppressWarnings({"requires-automatic", "requires-transitive-automatic"})
module com.chavaillaz.pipeline {

    requires transitive org.jspecify;
    requires transitive org.slf4j;

    requires static transitive org.reactivestreams;
    requires static transitive reactor.core;

    exports com.chavaillaz.pipeline;
    exports com.chavaillaz.pipeline.observer;
    exports com.chavaillaz.pipeline.reactor;
    exports com.chavaillaz.pipeline.summary;

}
