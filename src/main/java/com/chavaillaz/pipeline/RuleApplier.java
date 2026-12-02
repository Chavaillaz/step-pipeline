package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * Applies one of a list of rules to the value of a pipeline.
 *
 * @param <R> The type of the rules
 * @param <T> The type of the value
 */
@FunctionalInterface
public interface RuleApplier<R extends @Nullable Object, T extends @Nullable Object> {

    /**
     * Applies the rule.
     *
     * @param rule  The rule
     * @param value The value it applies to
     * @throws Exception If the rule fails or rejects the value
     */
    void apply(R rule, T value) throws Exception;

}
