package com.chavaillaz.pipeline;

import static org.slf4j.helpers.MessageFormatter.arrayFormat;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.jspecify.annotations.Nullable;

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
     * Formats the note.
     *
     * @return The pattern with its placeholders replaced by the arguments
     */
    public String message() {
        return arrayFormat(pattern, arguments.toArray()).getMessage();
    }

}
