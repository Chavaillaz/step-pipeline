package com.chavaillaz.pipeline.internal;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

@DisplayName("Durations")
class DurationsTest {

    @ParameterizedTest(name = "{0} ns reads {1}")
    @CsvSource(delimiter = '|', value = {
            "0              | <0.1 ms",
            "49999          | <0.1 ms",
            "50000          | 0.1 ms",
            "2000000        | 2.0 ms",
            "9940000        | 9.9 ms",
            "9960000        | 10 ms",
            "47100000       | 47 ms",
            "999400000      | 999 ms",
            "999600000      | 1.00 s",
            "5012000000     | 5.01 s",
            "9996000000     | 10.0 s",
            "59940000000    | 59.9 s",
            "59960000000    | 1 min 0 s",
            "125000000000   | 2 min 5 s"})
    @DisplayName("Writes a duration with the precision that matters at its scale")
    void formats(long nanos, String expected) {
        assertThat(Durations.format(Duration.ofNanos(nanos))).isEqualTo(expected);
    }

    @Test
    @DisplayName("Writes a negative duration as none, and one too long for nanoseconds as the longest")
    void boundsDurations() {
        assertThat(Durations.format(Duration.ofMillis(-5))).isEqualTo("<0.1 ms");
        assertThat(Durations.format(Duration.ofDays(400_000))).isEqualTo("153722867 min 17 s");
        assertThat(Durations.format(Duration.ofDays(-400_000))).isEqualTo("<0.1 ms");
    }

}
