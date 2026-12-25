package com.chavaillaz.pipeline;

import java.io.Serial;

/**
 * An exception whose message is its own text, which includes its message: reading either overflows the stack.
 */
public final class EndlessException extends RuntimeException {

    @Serial
    private static final long serialVersionUID = 1L;

    @Override
    public String getMessage() {
        return toString();
    }

}
