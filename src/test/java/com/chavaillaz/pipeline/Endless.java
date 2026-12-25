package com.chavaillaz.pipeline;

/**
 * A value whose text includes itself, as the ones of two objects referring to each other do: writing it overflows the
 * stack.
 */
public final class Endless {

    @Override
    public String toString() {
        return String.valueOf(this);
    }

}
