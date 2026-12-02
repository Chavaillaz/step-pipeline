package com.chavaillaz.pipeline.opentelemetry;

import java.lang.reflect.Method;
import java.util.Map;
import java.util.stream.Stream;

import io.opentelemetry.context.Context;
import org.jspecify.annotations.Nullable;

/**
 * The key under which the Reactor instrumentation of OpenTelemetry ({@code opentelemetry-reactor-3.1}) reads the
 * current context from the context of a subscription, found once, through reflection: the library does not depend on
 * that instrumentation, which only an application using it brings.
 */
final class ReactorContextKey {

    private static final String OPERATOR = "io.opentelemetry.instrumentation.reactor.v3_1.ContextPropagationOperator";
    private static final String REACTOR_CONTEXT = "reactor.util.context.Context";
    private static final @Nullable Object KEY = find();

    private ReactorContextKey() {
    }

    /**
     * Gives the entry making a context current for the operators of the instrumentation.
     *
     * @param context The context of the step
     * @return The entry, none without the instrumentation
     */
    static Map<Object, Object> entries(Context context) {
        Object key = KEY;
        return key == null ? Map.of() : Map.of(key, context);
    }

    /**
     * Finds the key by storing a context through the instrumentation into an empty context of Reactor, which then
     * holds that single entry, the key being private to the instrumentation.
     */
    private static @Nullable Object find() {
        try {
            ClassLoader loader = ReactorContextKey.class.getClassLoader();
            Class<?> operator = Class.forName(OPERATOR, false, loader);
            Class<?> reactorContext = Class.forName(REACTOR_CONTEXT, false, loader);
            Method store = operator.getMethod("storeOpenTelemetryContext", reactorContext, Context.class);
            Object stored = store.invoke(null, reactorContext.getMethod("empty").invoke(null), Context.root());
            Stream<?> entries = (Stream<?>) reactorContext.getMethod("stream").invoke(stored);
            return entries.findFirst()
                    .map(entry -> ((Map.Entry<?, ?>) entry).getKey())
                    .orElse(null);
        } catch (ReflectiveOperationException | LinkageError | RuntimeException absent) {
            return null;
        }
    }

}
