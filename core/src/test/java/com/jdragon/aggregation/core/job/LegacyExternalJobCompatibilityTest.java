package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.RecordGuard;
import com.jdragon.aggregation.core.plugin.RecordReceiver;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.spi.Reader;
import com.jdragon.aggregation.core.plugin.spi.Writer;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeResolvers;
import com.jdragon.aggregation.core.statistics.communication.RunStatus;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.util.List;

import static org.junit.Assert.*;

public class LegacyExternalJobCompatibilityTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();
    private String original;

    @Before public void setup() throws Exception {
        original = SystemConstants.CORE_CONFIG;
        SystemConstants.CORE_CONFIG = Files.writeString(temp.newFile().toPath(), "{}").toString();
    }

    @After public void cleanup() {
        SystemConstants.CORE_CONFIG = original;
        PluginRuntimeResolvers.reset();
    }

    @Test public void fusionConfigurationAndLegacyRunStatusRemainCompatible() {
        Configuration job = configuration();
        job.set("transformer", List.of(step("dx_substr", "1", "3"), step("dx_filter", "=", "234")));
        run(job, List.of("567"), 2, 1);
    }

    @Test public void externalJsonAndRunContextNeedNoStudioGuard() {
        Configuration job = configuration();
        job.set("transformer", List.of(step("dx_substr", "1", "3")));
        run(Configuration.from(job.toJSON()), List.of("234", "567"), 2, 0);
    }

    @Test public void groovyBusinessLogicStillTransformsBeforeOrdinaryOperation() {
        Configuration job = configuration();
        Configuration groovy = Configuration.newDefault();
        groovy.set("name", "dx_groovy");
        groovy.set("parameter.code", "record.setColumn(1, new StringColumn('a' + record.getColumn(1).asString())); return record;");
        job.set("transformer", List.of(groovy, step("dx_substr", "0", "3")));
        run(job, List.of("a12", "a45"), 2, 0);
        Configuration next = configuration();
        groovy.set("parameter.code", "record.setColumn(1, new StringColumn('b' + record.getColumn(1).asString())); return record;");
        next.set("transformer", List.of(groovy, step("dx_substr", "0", "3")));
        run(next, List.of("b12", "b45"), 2, 0);
    }

    @Test public void packagedBase64StillWorksWithoutStudio() {
        usePackagedPlugin("base64_str");
        Configuration job = configuration();
        job.set("transformer", List.of(step("base64_str", "encode", "standard", "UTF-8")));
        run(job, List.of("MTIzNDU=", "NDU2Nzg="), 2, 0);
    }

    @Test public void ordinaryJobKeepsBothEncryptionDirections() {
        usePackagedPlugin("aes_str");
        String key = java.util.Base64.getEncoder().encodeToString(new byte[16]);
        Configuration job = configuration();
        job.set("transformer", List.of(step("aes_str", key, "encrypt"), step("aes_str", key, "decrypt")));
        run(Configuration.from(job.toJSON()), List.of("12345", "45678"), 2, 0);
    }

    @Test public void jobLogDoesNotExposePositionalParametersOrInlineScripts() {
        Configuration job = configuration();
        Configuration groovy = Configuration.newDefault();
        groovy.set("name", "dx_groovy");
        groovy.set("parameter.code", "/*private-script-value*/return record;");
        job.set("transformer", List.of(step("aes_str", "synthetic-parameter", "encrypt"), groovy));
        String filtered = JobContainer.filterSensitiveConfiguration(job.clone()).toJSON();
        assertFalse(filtered.contains("synthetic-parameter"));
        assertFalse(filtered.contains("private-script-value"));
        assertTrue(filtered.contains("aes_str"));
        assertTrue(job.toJSON().contains("synthetic-parameter"));
    }

    @Test public void ordinaryGuardRetainsLegacyDirtyRecordStatistics() {
        Configuration job = configuration();
        Configuration groovy = Configuration.newDefault();
        groovy.set("name", "dx_groovy");
        groovy.set("parameter.code", "if (record.getColumn(1).asString() == '12345') throw new IllegalArgumentException('bad synthetic input'); return record;");
        job.set("transformer", List.of(groovy));
        run(job, List.of("45678"), 1, 0, 1, record -> {});
        run(Configuration.from(job.toJSON()), List.of("45678"), 1, 0, 1, null);
    }

    private void usePackagedPlugin(String code) {
        java.nio.file.Path root = java.nio.file.Path.of("../job-plugins/transformer", code, "target/aggregation/plugin/transformer", code);
        org.junit.Assume.assumeTrue(java.nio.file.Files.isRegularFile(root.resolve("transformer.json")));
        PluginRuntimeResolvers.install((type, name) ->
                new com.jdragon.aggregation.pluginloader.runtime.ResolvedPlugin(type, name, root, "legacy"));
    }

    private static Configuration configuration() {
        return Configuration.from("""
                {"core":{"plugin":{"reporter":[]},"container":{"taskGroup":{"reportInterval":10000,"sleepInterval":5}}},
                 "reader":{"type":"memory","config":{}},"writer":{"type":"counter","config":{}}}
                """);
    }

    private static Configuration step(String name, String... args) {
        Configuration step = Configuration.newDefault();
        step.set("name", name);
        step.set("parameter.columnIndex", 1);
        step.set("parameter.paras", List.of(args));
        return step;
    }

    private void run(Configuration configuration, List<String> values, long succeeded, long filtered) {
        run(configuration, values, succeeded, filtered, 0, null);
    }

    private void run(Configuration configuration, List<String> values, long succeeded, long filtered,
                     long errors, RecordGuard guard) {
        JobContainer job = new JobContainer(configuration);
        job.setRecordGuard(guard);
        job.setRunContext("jobId", 101L);
        job.setRunContext("instId", 202L);
        job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
            @Override public void startRead(RecordSender sender) {
                for (String value : List.of("12345", "45678")) {
                    Record row = sender.createRecord();
                    row.addColumn(new StringColumn("unchanged"));
                    row.addColumn(new StringColumn(value));
                    sender.sendToWriter(row);
                }
            }
        });
        List<String> output = new java.util.ArrayList<>();
        job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
            @Override public void startWrite(RecordReceiver receiver) {
                for (Record r; (r = receiver.getFromReader()) != null;) {
                    assertEquals("unchanged", r.getColumn(0).asString());
                    output.add(r.getColumn(1).asString());
                }
            }
        });
        job.start();
        assertEquals(State.SUCCEEDED, job.getJobCommunication().getState());
        assertEquals(values, output);
        RunStatus stats = new RunStatus(job.getJobPointReporter().getTrackCommunication());
        stats.initFore();
        assertEquals(succeeded, stats.getTransformerSuccess());
        assertEquals(filtered, stats.getTransformerFilter());
        assertEquals(errors, stats.getTransformerError());
    }
}
