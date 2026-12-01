package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.job.JobContainer;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.RecordReceiver;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.plugin.spi.Reader;
import com.jdragon.aggregation.core.plugin.spi.Writer;
import com.jdragon.aggregation.core.plugin.spi.collector.AbstractTaskPluginCollector;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.statistics.communication.CommunicationTool;
import com.jdragon.aggregation.core.streaming.job.*;
import com.jdragon.aggregation.core.transformer.TransformerExecution;
import com.jdragon.aggregation.core.transformer.TransformerRegistry;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import com.jdragon.aggregation.core.utils.TransformerUtil;
import com.jdragon.aggregation.pluginloader.ConfigParser;
import com.jdragon.aggregation.pluginloader.JarLoader;
import com.jdragon.aggregation.pluginloader.JarLoaderCenter;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeResolvers;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.zip.ZipFile;

import static org.junit.Assert.*;

/** Loads the implementation from the built plugin package, not target/classes. */
public class RegexFilterPackagedIT {

    private final String originalPluginHome = SystemConstants.PLUGIN_HOME;
    private final String originalCoreConfig = SystemConstants.CORE_CONFIG;
    private final String originalTransformerHome = TransformerRegistry.TRANSFORMER_HOME;
    private final List<String> afterFilterCalls = new CopyOnWriteArrayList<>();

    @Before
    public void configurePackagedPluginDirectory() throws Exception {
        Path home = Path.of("target", "aggregation").toAbsolutePath();
        Path configuration = Path.of("target", "packaged-it-core.json").toAbsolutePath();
        Files.writeString(configuration, "{}", StandardCharsets.UTF_8);
        SystemConstants.PLUGIN_HOME = home.resolve("plugin").toString();
        SystemConstants.CORE_CONFIG = configuration.toString();
        TransformerRegistry.TRANSFORMER_HOME = home.resolve("plugin/transformer").toString();
        clearLoaderCaches();
        RecordingCollector.dirtyRecords.clear();
    }

    @After
    public void restorePluginDirectory() {
        SystemConstants.PLUGIN_HOME = originalPluginHome;
        SystemConstants.CORE_CONFIG = originalCoreConfig;
        TransformerRegistry.TRANSFORMER_HOME = originalTransformerHome;
        clearLoaderCaches();
    }

    @Test
    public void packagedJarMetadataTemplateAndSharedInstanceHaveTheSameContract() throws Exception {
        try {
            Class.forName("com.jdragon.aggregation.transformer.impl.RegexFilter", false, getClass().getClassLoader());
            fail("Plugin implementation must not be on the integration test application classpath");
        } catch (ClassNotFoundException expected) {
            // Only the packaged JAR can supply the implementation.
        }
        List<TransformerExecution> executions = TransformerUtil.buildTransformerInfo(configuration(), List.of(marker()));
        assertEquals(3, executions.size());
        Class<?> implementation = executions.get(0).getTransformer().getClass();
        assertTrue(implementation.getClassLoader() instanceof JarLoader);
        assertSame(executions.get(0).getTransformer(), executions.get(1).getTransformer());
        Path loadedFrom = Path.of(implementation.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertEquals(Path.of("target/aggregation/plugin/transformer/regex_filter/regex_filter-1.0_jdk17-SNAPSHOT.jar")
                .toAbsolutePath().normalize(), loadedFrom.toAbsolutePath().normalize());
        assertArrayEquals(new Object[]{1, "save", "[A-Z]{2}[0-9]+"}, executions.get(0).getFinalParas());
        assertArrayEquals(new Object[]{1, "delete", "ZZ[0-9]+"}, executions.get(1).getFinalParas());
        assertNotNull(executions.get(0).getTransformer().evaluate(row("AB12"), executions.get(0).getFinalParas()));
        assertNull(executions.get(1).getTransformer().evaluate(row("ZZ9"), executions.get(1).getFinalParas()));
        assertNotNull(executions.get(0).getTransformer().evaluate(row("ZZ9"), executions.get(0).getFinalParas()));

        Path directory = loadedFrom.getParent();
        Configuration metadata = Configuration.from(directory.resolve("transformer.json").toFile());
        assertEquals("regex_filter", metadata.getString("name"));
        assertEquals(implementation.getName(), metadata.getString("class"));
        Configuration template = Configuration.from(directory.resolve("plugin_job_template.json").toFile());
        assertEquals("regex_filter", template.getString("name"));
        assertEquals(List.of("save", "^[A-Z]{2}[0-9]+$"), template.getList("parameter.paras", String.class));
        try (ZipFile archive = new ZipFile("target/regex_filter.zip")) {
            Set<String> entries = new HashSet<>();
            archive.stream().filter(entry -> !entry.isDirectory()).forEach(entry -> entries.add(entry.getName()));
            assertEquals(Set.of("transformer.json", "plugin_job_template.json", "README.md",
                    "regex_filter-1.0_jdk17-SNAPSHOT.jar"), entries);
        }
    }

    @Test(timeout = 20000)
    public void batchFiltersWholeRowsCountsThemAndStopsTheirSubsequentTransformers() {
        List<Record> input = Arrays.asList(row("AB12"), row("12AB"), row("ZZ9"), row("abc"), row(null), row(""));
        List<String> output = Collections.synchronizedList(new ArrayList<>());
        JobContainer container = new JobContainer(configuration());
        container.addConsumerTransformer(marker());
        container.addConsumerPlugin(PluginType.READER, (plugin, peer) -> new Reader.Job() {
            @Override
            public void startRead(RecordSender sender) {
                input.forEach(sender::sendToWriter);
            }
        });
        container.addConsumerPlugin(PluginType.WRITER, (plugin, peer) -> writer(output));
        container.start();

        assertEquals(State.SUCCEEDED, container.getJobCommunication().getState());
        assertEquals(List.of("AB12"), output);
        assertEquals(output, afterFilterCalls);
        assertStatistics(container.getJobCommunication(), 6, 5);
        assertTrue(RecordingCollector.dirtyRecords.isEmpty());
        assertEquals("ZZ9", input.get(2).getColumn(1).asString());
    }

    @Test(timeout = 20000)
    public void streamingMicroBatchesFilterAndCommitIncludingFullyFilteredBatches() {
        List<StreamingBatch> batches = List.of(batch("one", "AB12", "invalid", "ZZ3"),
                batch("two", ""), batch("three", "XY2", "ZZ7"));
        List<String> output = Collections.synchronizedList(new ArrayList<>());
        List<String> committed = new ArrayList<>();
        AtomicInteger next = new AtomicInteger();
        AtomicInteger aborted = new AtomicInteger();
        StreamingSource source = context -> new StreamingSession() {
            @Override
            public StreamingBatch pollBatch(StreamingPollRequest request) {
                int index = next.getAndIncrement();
                return index < batches.size() ? batches.get(index) : StreamingBatch.empty();
            }

            @Override
            public void commit(StreamingCheckpoint checkpoint) {
                assertEquals("three".equals(checkpoint.getBatchId()) ? 2 : 1, output.size());
                committed.add(checkpoint.getBatchId());
            }

            @Override
            public void abort(StreamingCheckpoint checkpoint, Throwable failure) {
                aborted.incrementAndGet();
            }

            @Override
            public void close() {
            }
        };
        Configuration configuration = configuration();
        configuration.set("streaming.batchRetryCount", 0);
        StreamingJobContainer container = new StreamingJobContainer(configuration, source);
        container.addConsumerTransformer(marker());
        container.addConsumerPlugin(PluginType.WRITER, (plugin, peer) -> writer(output));
        List<Communication> statistics = new ArrayList<>();
        container.setListener(new StreamingJobListener() {
            @Override
            public void onBatchCommitted(StreamingBatch batch, Communication communication, long elapsed) {
                statistics.add(communication);
                if (statistics.size() == batches.size()) {
                    container.requestStop();
                }
            }
        });
        try {
            container.start();
        } finally {
            container.cancel();
        }
        assertEquals(List.of("AB12", "XY2"), output);
        assertEquals(output, afterFilterCalls);
        assertEquals(List.of("one", "two", "three"), committed);
        assertEquals(0, aborted.get());
        assertEquals("three", container.getLastCommittedCheckpoint().getBatchId());
        assertStatistics(statistics.get(0), 3, 2);
        assertStatistics(statistics.get(1), 1, 1);
        assertStatistics(statistics.get(2), 2, 1);
        assertTrue(RecordingCollector.dirtyRecords.isEmpty());
    }

    private Transformer marker() {
        return new Transformer() {
            { setTransformerName("dx_regex_marker"); }

            @Override
            public Record evaluate(Record record, Object... paras) {
                afterFilterCalls.add(record.getColumn(1).asString());
                return record;
            }
        };
    }

    private static void assertStatistics(Communication communication, long processed, long filtered) {
        // The framework counts normally filtered rows as successful transformer evaluations.
        assertEquals(processed, communication.getLongCounter(CommunicationTool.TRANSFORMER_SUCCEED_RECORDS).longValue());
        assertEquals(filtered, communication.getLongCounter(CommunicationTool.TRANSFORMER_FILTER_RECORDS).longValue());
        assertEquals(0L, communication.getLongCounter(CommunicationTool.TRANSFORMER_FAILED_RECORDS).longValue());
        assertEquals(0L, communication.getLongCounter(CommunicationTool.READ_FAILED_RECORDS).longValue());
    }

    private static Configuration configuration() {
        Configuration configuration = Configuration.from("{"
                + "\"core\":{\"plugin\":{\"reporter\":[]},"
                + "\"container\":{\"taskGroup\":{\"reportInterval\":20,\"sleepInterval\":5}}},"
                + "\"reader\":{\"type\":\"test\",\"config\":{}},"
                + "\"writer\":{\"type\":\"test\",\"config\":{}},"
                + "\"transformer\":["
                + "{\"name\":\"regex_filter\",\"parameter\":{\"columnIndex\":1,\"paras\":[\"save\",\"[A-Z]{2}[0-9]+\"]}},"
                + "{\"name\":\"regex_filter\",\"parameter\":{\"columnIndex\":1,\"paras\":[\"delete\",\"ZZ[0-9]+\"]}},"
                + "{\"name\":\"dx_regex_marker\",\"parameter\":{\"columnIndex\":1,\"paras\":[]}}]}");
        configuration.set("core.plugin.collector", RecordingCollector.class.getName());
        return configuration;
    }

    private static Writer.Job writer(List<String> output) {
        return new Writer.Job() {
            @Override
            public void startWrite(RecordReceiver receiver) {
                Record record;
                while ((record = receiver.getFromReader()) != null) {
                    assertEquals("before", record.getColumn(0).asString());
                    assertEquals("after", record.getColumn(2).asString());
                    output.add(record.getColumn(1).asString());
                }
            }
        };
    }

    private static StreamingBatch batch(String id, String... values) {
        List<Record> records = new ArrayList<>();
        for (String value : values) {
            records.add(row(value));
        }
        return new StreamingBatch(records, new StreamingCheckpoint(id, Map.of("offset", values.length)),
                1_700_000_000_000L, 0L);
    }

    private static DefaultRecord row(String value) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("before"));
        record.addColumn(new StringColumn(value));
        record.addColumn(new StringColumn("after"));
        return record;
    }

    private static void clearLoaderCaches() {
        PluginRuntimeResolvers.reset();
        ConfigParser.clearCache();
        JarLoaderCenter.clearJarLoader();
    }

    public static final class RecordingCollector extends AbstractTaskPluginCollector {
        private static final List<Record> dirtyRecords = new CopyOnWriteArrayList<>();

        public RecordingCollector(Configuration configuration, Communication communication, PluginType type) {
            super(configuration, communication, type);
        }

        @Override
        public void collectDirtyRecord(Record record, Throwable failure, String message) {
            dirtyRecords.add(record);
            super.collectDirtyRecord(record, failure, message);
        }
    }
}
