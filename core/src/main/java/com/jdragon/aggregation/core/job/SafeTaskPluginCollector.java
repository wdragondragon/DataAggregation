package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.TaskPluginCollector;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.statistics.communication.CommunicationTool;
import com.jdragon.aggregation.pluginloader.type.IPluginType;

/** Never hand a failed managed row, exception or message to a logging collector. */
final class SafeTaskPluginCollector extends TaskPluginCollector {
    private final Communication communication;
    private final IPluginType type;
    private final TaskPluginCollector ordinary;

    SafeTaskPluginCollector(Communication communication, IPluginType type, TaskPluginCollector ordinary) {
        this.communication = communication;
        this.type = type;
        this.ordinary = ordinary;
    }

    @Override public void collectDirtyRecord(Record row, Throwable cause, String message) {
        // A legacy reader may catch a failed send and try to collect the original input.
        if (communication.getState() == State.FAILED) {
            throw new IllegalStateException("Job already failed");
        }
        if (ordinary != null) {
            ordinary.collectDirtyRecord(row, cause, message);
            return;
        }
        communication.increaseCounter(type == PluginType.READER
                ? CommunicationTool.READ_FAILED_RECORDS : CommunicationTool.WRITE_FAILED_RECORDS, 1);
        throw communication.failSafely("Dirty record rejected");
    }

    @Override public void collectMessage(String key, String value) {
        if (ordinary != null && communication.getState() != State.FAILED) ordinary.collectMessage(key, value);
    }
}
