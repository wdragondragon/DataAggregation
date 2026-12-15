package com.jdragon.aggregation.core.consistency;

import com.alibaba.fastjson.JSONObject;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.consistency.model.ComparisonResult;
import com.jdragon.aggregation.core.consistency.model.ConsistencyRule;
import com.jdragon.aggregation.core.consistency.model.DifferenceRecord;
import com.jdragon.aggregation.core.consistency.model.OutputConfig;
import com.jdragon.aggregation.core.consistency.service.AdaptiveSortMergeConsistencyExecutor;
import com.jdragon.aggregation.core.consistency.service.DataSourcePluginManager;
import com.jdragon.aggregation.core.consistency.service.FileResultRecorder;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.spi.Reader;

import java.util.List;
import com.jdragon.aggregation.core.consistency.service.ResultRecorder;
import com.jdragon.aggregation.core.consistency.model.ResolutionResult;

/**
 * 实验模式 {@code consistency-sortmerge} 的 reader 入口。
 *
 * <p>负责使用现有规则配置启动自适应 sort-merge consistency 执行器，并把差异结果
 * 投影到 writer 侧。
 */
public class SortMergeConsistencyReader extends Reader.Job {

    private ConsistencyRule rule;
    private boolean writerOnly;

    /** Opt-in by the host before init. Older readers must not be used for managed output. */
    public void requireWriterOnlyOutput() {
        this.writerOnly = true;
    }

    private static final class WriterOnlyRecorder implements ResultRecorder {
        @Override public void recordComparisonResult(ComparisonResult result) {}
        @Override public String recordDifferences(List<DifferenceRecord> differences) { return null; }
        @Override public List<ResolutionResult> recordResolutionResults(ComparisonResult result, List<DifferenceRecord> differences) { return List.of(); }
        @Override public String generateReport(ComparisonResult result, List<DifferenceRecord> differences) { return null; }
        @Override public String generateReport(ComparisonResult result, List<DifferenceRecord> differences, OutputConfig config) { return null; }
    }
    private AdaptiveSortMergeConsistencyExecutor executor;
    private DataSourcePluginManager pluginManager;
    private List<String> targetColumns;
    private final ConsistencyRecordProjector projector = new ConsistencyRecordProjector();

    @Override
    public void init() {
        Configuration configuration = getPluginJobConf();
        this.rule = ConsistencyRule.fromConfig(configuration);
        if (rule.getOutputConfig() == null) {
            OutputConfig outputConfig = new OutputConfig();
            outputConfig.setOutputPath("./consistency-results");
            rule.setOutputConfig(outputConfig);
        }

        pluginManager = new DataSourcePluginManager();
        String outputDirectory = rule.getOutputConfig().getOutputPath();
        if (outputDirectory == null || outputDirectory.trim().isEmpty()) {
            outputDirectory = "./consistency-results";
        }
        if (writerOnly) {
            // storeDifferences populates the in-memory projection. The recorder writes nothing.
            rule.getOutputConfig().setStoreDifferences(true);
            rule.getOutputConfig().setGenerateReport(false);
            rule.getOutputConfig().setStoreResolutionResults(false);
        }
        this.executor = new AdaptiveSortMergeConsistencyExecutor(pluginManager,
                writerOnly ? new WriterOnlyRecorder() : new FileResultRecorder(outputDirectory));
        this.targetColumns = getPeerPluginJobConf().getList("columns", String.class);
    }

    @Override
    public void startRead(RecordSender recordSender) {
        ComparisonResult result = executor.execute(rule);
        if (ComparisonResult.Status.FAILED.equals(result.getStatus())) {
            if (writerOnly) throw new IllegalStateException("Managed consistency comparison failed");
            Object error = result.getSummary() == null ? null : result.getSummary().get("error");
            throw new RuntimeException("Consistency sort-merge failed: "
                    + (error == null ? "executor returned FAILED" : String.valueOf(error)));
        }
        List<DifferenceRecord> differences = result.getDifferenceRecords();
        if (differences != null) {
            for (DifferenceRecord difference : differences) {
                recordSender.sendToWriter(projector.project(rule.getRuleId(),
                        writerOnly ? managedProjection(difference) : difference, targetColumns));
            }
        }
        if (writerOnly) return;
        getJobPointReporter().getTrackCommunication().addMessage("consistency_summary", JSONObject.toJSONString(result.getSummary()));
        getJobPointReporter().getTrackCommunication().addMessage("consistency_result", JSONObject.toJSONString(result));
    }

    // Source plugins may read additional columns. Never serialize those or private resolution details.
    private DifferenceRecord managedProjection(DifferenceRecord raw) {
        DifferenceRecord projected = new DifferenceRecord();
        projected.setRecordId(raw.getRecordId());
        projected.setConflictType(raw.getConflictType());
        projected.setDiscrepancyScore(raw.getDiscrepancyScore());
        projected.setMissingSources(raw.getMissingSources());
        var required = new java.util.LinkedHashSet<>(rule.getMatchKeys());
        required.addAll(rule.getCompareFields());
        raw.getMatchKeyValues().forEach((name, value) -> {
            if (rule.getMatchKeys().contains(name)) projected.getMatchKeyValues().put(name, value);
        });
        raw.getDifferences().forEach((name, value) -> {
            if (rule.getCompareFields().contains(name)) projected.addDifference(name, value);
        });
        raw.getSourceValues().forEach((alias, values) -> {
            var fields = new java.util.LinkedHashMap<String,Object>();
            if (values != null) values.forEach((name, value) -> {
                if (required.contains(name)) fields.put(name, value);
            });
            projected.addSourceValue(alias, fields);
        });
        return projected;
    }

    @Override
    public void destroy() {
        if (pluginManager != null) {
            pluginManager.clearCache();
        }
    }
}
