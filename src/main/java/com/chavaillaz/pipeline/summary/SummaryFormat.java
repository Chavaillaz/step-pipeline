package com.chavaillaz.pipeline.summary;

/**
 * How the summary of a run lays out its steps, and the steps of the runs nested in them.
 */
public enum SummaryFormat {

    /**
     * Every step on the line of the run, which a search engine shows as one value, the steps of a nested run within
     * brackets after their step:
     * {@code order-intake [ORD-4711] succeeded in 48 ms: ✔ parse 2.0 ms, ✔ validate 0.1 ms, ✔ persist 14 ms}
     */
    LINE,

    /**
     * Each step on a line of its own, below the one of the run, written as on one line, the steps of a nested run
     * indented under their step. Unlike a table, it reads the same in a proportional font.
     */
    LIST,

    /**
     * Each step on a line of its own, below the one of the run, aligned in columns, the steps of a nested run
     * indented under their step.
     */
    TABLE,

    /**
     * Each step on a line of its own, below the one of the run, aligned in columns, the lines of a tree joining the
     * steps of a nested run to their step:
     * <pre>
     * order-intake [ORD-4712] rejected by validate/amount in 2.4 ms
     * ├─ ✔ parse        2.0 ms
     * ├─ ✘ validate     0.3 ms
     * │  ├─ ✔ currency  0.1 ms
     * │  └─ ✘ amount    0.1 ms  amount must be positive
     * └─ · persist
     * </pre>
     * The lines are drawn in ASCII when every symbol is, such as with {@link Symbols#ASCII}.
     */
    TREE,

    /**
     * As {@link #TREE}, with a bar showing when each step ran, the run spanning 20 characters:
     * <pre>
     * checkout [ORD-4711] succeeded in 316 ms
     * ├─ ✔ parse    2.0 ms  ▏
     * ├─ ✔ stock    120 ms  ███████▊
     * ├─ ✔ fraud    300 ms  ███████████████████▏
     * ├─ ✔ credit    80 ms  █████▎
     * └─ ✔ persist   14 ms                     █
     * </pre>
     * The lines and bars are drawn in ASCII when every symbol is, such as with {@link Symbols#ASCII}.
     */
    TIMELINE

}
