package com.chavaillaz.pipeline.observer;

import org.jspecify.annotations.Nullable;

/**
 * A run starting.
 *
 * @param pipeline The name of the pipeline
 * @param key      What identifies the run, if known when it starts
 */
public record RunStart(String pipeline, @Nullable String key) {
}
