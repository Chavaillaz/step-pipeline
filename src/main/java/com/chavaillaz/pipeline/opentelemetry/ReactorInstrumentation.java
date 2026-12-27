package com.chavaillaz.pipeline.opentelemetry;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

import io.opentelemetry.context.Context;
import org.jspecify.annotations.Nullable;
import reactor.util.context.ContextView;

/**
 * The Reactor instrumentation of OpenTelemetry ({@code opentelemetry-reactor-3.1}), whose operators read the current
 * context from the context of a subscription. It is found through reflection: the library does not depend on it, only
 * an application using it brings it.
 */
final class ReactorInstrumentation {

    private static final String OPERATOR = "io.opentelemetry.instrumentation.reactor.v3_1.ContextPropagationOperator";
    private static final @Nullable Method STORE = find();

    private ReactorInstrumentation() {
    }

    /**
     * Gives the entries making a context current for the operators of the instrumentation.
     *
     * @param context The context of the step, or of its run when the step has no span
     * @return The entries, none without the instrumentation
     */
    static Map<Object, Object> entries(Context context) {
        try {
            return STORE != null ? entries(STORE, context) : Map.of();
        } catch (ReflectiveOperationException error) {
            // Logged as the failure of an observer, the step going on without them
            throw new IllegalStateException("The Reactor instrumentation did not store the context", error);
        }
    }

    /**
     * Lets the instrumentation store a context itself, and gives the entries it stored. Under the Java agent, which
     * changes the method, they hold the context of the agent, the only one its operators can read.
     *
     * @param store   The method storing a context of OpenTelemetry into one of Reactor
     * @param context The context to store
     * @return The entries stored
     * @throws ReflectiveOperationException if the method fails
     */
    static Map<Object, Object> entries(Method store, Context context) throws ReflectiveOperationException {
        Map<Object, Object> entries = new HashMap<>();
        ContextView stored = (ContextView) store.invoke(null, reactor.util.context.Context.empty(), context);
        stored.forEach(entries::put);
        return entries;
    }

    /**
     * Finds the method storing a context, trying it once: the instrumentation is taken for absent when it has none, or
     * when it fails, such as in a version made for another one of OpenTelemetry.
     */
    private static @Nullable Method find() {
        try {
            Method store = Class.forName(OPERATOR, false, ReactorInstrumentation.class.getClassLoader())
                    .getMethod("storeOpenTelemetryContext", reactor.util.context.Context.class, Context.class);
            entries(store, Context.root());
            return store;
        } catch (ReflectiveOperationException | LinkageError | RuntimeException absent) {
            return null;
        }
    }

}
