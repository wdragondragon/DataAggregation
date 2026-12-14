package com.jdragon.aggregation.core.transformer;

import com.jdragon.aggregation.commons.element.Record;

/**
 * Optional integration hooks for a single ordered transformer list. Ordinals are zero-based.
 * The runtime belongs to its caller and is never serialized with the job configuration.
 */
public interface TransformerRuntime {
    /** Called once before compiling each job, including each bounded streaming attempt. */
    default void initialize() {}

    /** The positional argument array is complete and local to this execution. */
    default void bind(int ordinal, TransformerExecution step) {}

    /** Validate the completed list, including the empty list, before starting a reader. */
    default void verify(int stepCount) {}

    /** Runs against the isolated working row immediately before the step. */
    default void beforeStep(int ordinal, Record row) {}

    /** A null row denotes a filter result. The runtime can reject it by throwing. */
    default void afterStep(int ordinal, Record row) {}

    /** Abort instead of disclosing a row to a dirty-record collector. */
    default boolean suppressDirtyRecords() { return false; }
}
