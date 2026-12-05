package com.chavaillaz.pipeline;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

@DisplayName("Note")
class NoteTest {

    final IOException refused = new IOException("refused");

    @Test
    @DisplayName("Replaces each placeholder with an argument, as SLF4J does")
    void formats() {
        assertThat(Note.of("tier {} read from {}", "gold", "cache").message()).isEqualTo("tier gold read from cache");
    }

    @Test
    @DisplayName("Describes an exception given last without placeholder after the message")
    void describesException() {
        assertThat(Note.of("cache unavailable", refused).message())
                .isEqualTo("cache unavailable: IOException: refused");
        assertThat(Note.of("cache {} unavailable", "eu", refused).message())
                .isEqualTo("cache eu unavailable: IOException: refused");
    }

    @Test
    @DisplayName("Fills the placeholder left for an exception given last")
    void fillsException() {
        assertThat(Note.of("cache unavailable: {}", refused).message())
                .isEqualTo("cache unavailable: java.io.IOException: refused");
    }

}
