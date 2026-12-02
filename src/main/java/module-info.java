/**
 * Pipelines running the steps of a process on an input, such as the rules a message goes through, and writing one
 * summary per run rather than a line per step.
 * <ul>
 *     <li>{@link com.chavaillaz.pipeline}: the synchronous pipeline, its results and its settings</li>
 *     <li>{@link com.chavaillaz.pipeline.summary}: how the summary is laid out, and the writer replacing it</li>
 *     <li>{@link com.chavaillaz.pipeline.observer}: what an observer of the runs implements</li>
 * </ul>
 */
module com.chavaillaz.pipeline {

    requires transitive org.jspecify;
    requires transitive org.slf4j;

    exports com.chavaillaz.pipeline;
    exports com.chavaillaz.pipeline.observer;
    exports com.chavaillaz.pipeline.summary;

}
