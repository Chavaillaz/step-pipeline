package com.chavaillaz.pipeline.internal;

import org.jspecify.annotations.Nullable;

/**
 * Gives a function of a builder the type the pipeline runs it with, its value being the one of the step before,
 * whose type the builder tracks: the only unchecked cast of the builders.
 */
public final class Erased {

    private Erased() {
    }

    /**
     * Gives an object the type it is used with.
     *
     * @param value The object, such as a function a builder was given
     * @param <T>   The type it is used with
     * @return The same object
     */
    @SuppressWarnings("unchecked")
    public static <T extends @Nullable Object> T of(@Nullable Object value) {
        return (T) value;
    }

}
