package com.chavaillaz.pipeline;

import org.jspecify.annotations.Nullable;

/**
 * Applies one of a list of rules to the value of an asynchronous pipeline, giving the publisher or the stage that
 * verifies it.
 *
 * @param <R> The type of the rules
 * @param <T> The type of the value
 * @param <P> The type of the publisher or stage
 */
@FunctionalInterface
public interface RuleFunction<R extends @Nullable Object, T extends @Nullable Object, P> {

    /**
     * Applies the rule.
     *
     * @param rule  The rule
     * @param value The value it applies to
     * @return The publisher or stage completing once the rule holds, or failing when it does not
     * @throws Exception If the rule cannot be applied
     */
    P apply(R rule, T value) throws Exception;

}
