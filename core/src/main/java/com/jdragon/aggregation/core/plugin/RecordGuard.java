package com.jdragon.aggregation.core.plugin;

import com.jdragon.aggregation.commons.element.Record;

/** Read-only validation immediately before returning an already transformed row to the writer. */
@FunctionalInterface
public interface RecordGuard {
    void validate(Record record);
}
