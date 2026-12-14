package com.jdragon.aggregation.core.transport.exchanger;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.TaskPluginCollector;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.statistics.communication.CommunicationTool;
import com.jdragon.aggregation.core.transformer.TransformerErrorCode;
import com.jdragon.aggregation.core.transformer.TransformerExecution;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import com.jdragon.aggregation.core.transformer.TransformerInvoker;
import com.jdragon.aggregation.core.transformer.TransformerRuntime;
import com.jdragon.aggregation.core.transformer.TransformerFailurePolicy;
import com.jdragon.aggregation.core.enums.State;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.List;

/** Runs the ordered transformer list on the sender, before channel buffering. */
public abstract class TransformerExchanger {

    private static final Logger LOG = LoggerFactory.getLogger(TransformerExchanger.class);
    private final TransformerExecution[] transformerExecs;
    private boolean failOnDirty;
    private TransformerRuntime runtime;
    private boolean suppressDirty;

    public void setTransformerRuntime(TransformerRuntime runtime) {
        this.runtime = runtime;
        suppressDirty = runtime != null && runtime.suppressDirtyRecords();
    }

    public void setFailOnDirty(boolean value) { failOnDirty = value; }

    protected final Communication currentCommunication;

    protected final TaskPluginCollector pluginCollector;

    private long totalElapsedNanos = 0;
    private long totalFilterRecords = 0;
    private long totalSuccessRecords = 0;
    private long totalFailedRecords = 0;

    public TransformerExchanger(List<TransformerExecution> transformerExecs, Communication communication, final TaskPluginCollector pluginCollector) {
        this.transformerExecs = transformerExecs == null ? new TransformerExecution[0]
                : transformerExecs.toArray(TransformerExecution[]::new);
        this.currentCommunication = communication;
        this.pluginCollector = pluginCollector;
    }

    protected final void requireActive() {
        if (currentCommunication != null && currentCommunication.getState() == State.FAILED) {
            throw new IllegalStateException("Job already failed");
        }
    }

    public Record doTransformer(Record record) {
        requireActive();
        if (transformerExecs.length == 0) return record;
        long started = System.nanoTime();
        Record result = record;
        int ordinal = 0;
        try {
            for (; ordinal < transformerExecs.length; ordinal++) {
                TransformerExecution step = transformerExecs[ordinal];
                if (!step.isChecked() || suppressDirty || step.getFailurePolicy() == TransformerFailurePolicy.FAIL_FAST) {
                    Integer index = step.getColumnIndex();
                    if (index != null && (index < 0 || index >= result.getColumnNumber())) {
                        throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                                String.format("columnIndex[%s] out of bound[%s]. name=%s",
                                        index, result.getColumnNumber(), step.getTransformerName()));
                    }
                    if (!step.isChecked()) step.setChecked(true);
                }
                // Preserve legacy per-step cloning. A managed chain uses one isolated working row.
                if (ordinal == 0 || !suppressDirty) result = ((DefaultRecord) result).clone();
                if (runtime != null) runtime.beforeStep(ordinal, result);
                result = TransformerInvoker.invoke(step, result);
                if (runtime != null) runtime.afterStep(ordinal, result);
                if (result == null) {
                    totalFilterRecords++;
                    break;
                }
            }
        } catch (Exception | LinkageError failure) {
            totalElapsedNanos += System.nanoTime() - started;
            TransformerExecution step = transformerExecs[ordinal];
            if (failOnDirty || suppressDirty || step.getFailurePolicy() == TransformerFailurePolicy.FAIL_FAST) {
                totalFailedRecords++;
                String message = "Transformation failed at step " + ordinal;
                if (currentCommunication == null) throw new IllegalStateException(message);
                doStat();
                throw currentCommunication.failSafely(message);
            }
            if (failure instanceof LinkageError error) throw error;
            // Invalid configuration is fatal even for an ordinary job, as in the original SPI.
            if (!step.isChecked() && failure instanceof AggregationException invalid) throw invalid;
            totalFailedRecords++;
            String message = String.format("transformer(%s) has Exception(%s)", step.getTransformerName(),
                    failure.getMessage());
            LOG.error(message, failure);
            pluginCollector.collectDirtyRecord(record, message);
            return null;
        }
        totalElapsedNanos += System.nanoTime() - started;
        // Historical statistics count intentionally filtered rows as successful transformations.
        totalSuccessRecords++;
        return result;
    }

    public void doStat() {
        currentCommunication.setLongCounter(CommunicationTool.TRANSFORMER_SUCCEED_RECORDS, totalSuccessRecords);
        currentCommunication.setLongCounter(CommunicationTool.TRANSFORMER_FAILED_RECORDS, totalFailedRecords);
        currentCommunication.setLongCounter(CommunicationTool.TRANSFORMER_FILTER_RECORDS, totalFilterRecords);
        currentCommunication.setLongCounter(CommunicationTool.TRANSFORMER_USED_TIME, totalElapsedNanos);
    }

}
