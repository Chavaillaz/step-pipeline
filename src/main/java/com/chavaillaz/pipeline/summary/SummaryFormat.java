package com.chavaillaz.pipeline.summary;

/**
 * How the summary of a run lays out its steps.
 */
public enum SummaryFormat {

    /**
     * Every step on the line of the run, which a search engine shows as one value:
     * {@code order-intake [ORD-4711] succeeded in 48 ms: ✔ parse 2.0 ms, ✔ validate 0.1 ms, ✔ persist 14 ms}
     */
    LINE,

    /**
     * Each step on a line of its own, below the one of the run, aligned in columns.
     */
    TABLE

}
