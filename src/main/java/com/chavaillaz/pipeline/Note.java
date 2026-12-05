package com.chavaillaz.pipeline;

import static org.slf4j.helpers.MessageFormatter.arrayFormat;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.jspecify.annotations.Nullable;
import org.slf4j.helpers.FormattingTuple;

import com.chavaillaz.pipeline.internal.Results;

/**
 * A remark a step made while running, formatted only when shown.
 *
 * @param pattern   The message, with a {@code {}} placeholder for each argument, as SLF4J formats it
 * @param arguments The values replacing the placeholders
 */
public record Note(String pattern, List<@Nullable Object> arguments) {

    /**
     * Creates a note, keeping a copy of its arguments.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders, {@code null} ones included
     */
    public Note {
        arguments = Collections.unmodifiableList(Arrays.asList(arguments.toArray()));
    }

    /**
     * Creates a note from the arguments of a call.
     *
     * @param pattern   The message, with a {@code {}} placeholder for each argument
     * @param arguments The values replacing the placeholders, a {@code null} array being one {@code null} argument
     * @return The note
     */
    public static Note of(String pattern, @Nullable Object @Nullable ... arguments) {
        return new Note(pattern, arguments != null ? Arrays.asList(arguments) : Collections.singletonList(null));
    }

    /**
     * Formats the note. An exception given last, as to a log line, fills a placeholder left for it, or is described
     * after the message otherwise, a note having no stack trace to show it with.
     *
     * @return The pattern with its placeholders replaced by the arguments
     */
    public String message() {
        Object[] values = arguments.toArray();
        FormattingTuple formatted = arrayFormat(pattern, values);
        Throwable error = formatted.getThrowable();
        if (error == null) {
            return formatted.getMessage();
        }
        // SLF4J sets an exception given last apart, for the stack trace of the event, even with a placeholder for it
        String filled = arrayFormat(pattern, values, null).getMessage();
        return filled.equals(formatted.getMessage()) ? filled + ": " + Results.describe(error) : filled;
    }

}
