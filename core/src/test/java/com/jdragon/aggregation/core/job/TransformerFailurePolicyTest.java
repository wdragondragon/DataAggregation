package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.RecordReceiver;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.plugin.spi.Reader;
import com.jdragon.aggregation.core.plugin.spi.Writer;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.statistics.communication.CommunicationTool;
import com.jdragon.aggregation.core.transformer.TransformerRuntime;
import com.jdragon.aggregation.core.transport.channel.memory.MemoryChannel;
import com.jdragon.aggregation.core.transport.exchanger.BufferedRecordTransformerExchanger;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import com.jdragon.aggregation.core.utils.TransformerUtil;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeResolvers;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeSession;
import com.jdragon.aggregation.pluginloader.runtime.ResolvedPlugin;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.UnaryOperator;
import javax.crypto.Cipher;
import javax.crypto.spec.SecretKeySpec;

import static org.junit.Assert.*;

public class TransformerFailurePolicyTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();
    private String original;
    private static final String PRIVATE = "test-only-input";
    private static final TransformerRuntime MANAGED = new TransformerRuntime() {
        @Override public boolean suppressDirtyRecords() { return true; }
    };

    @Before public void setup() throws Exception {
        original = SystemConstants.CORE_CONFIG;
        SystemConstants.CORE_CONFIG = Files.writeString(temp.newFile().toPath(), "{}").toString();
    }

    @After public void cleanup() {
        SystemConstants.CORE_CONFIG = original;
        PluginRuntimeResolvers.reset();
    }

    private Configuration config(String policy) {
        Configuration config = Configuration.from("""
            {"core":{"plugin":{"reporter":[]},"container":{"taskGroup":{"sleepInterval":5}}},
             "reader":{"type":"synthetic","config":{}},"writer":{"type":"counter","config":{}}}
            """);
        config.set("transformer", List.of(Map.of("name", "dx_test", "failurePolicy", policy,
                "parameter", Map.of("columnIndex", 0))));
        return config;
    }

    private Transformer plugin(UnaryOperator<Record> action) {
        Transformer t = new Transformer() {
            @Override public Record evaluate(Record row, Object... params) { return action.apply(row); }
        };
        t.setTransformerName("dx_test");
        return t;
    }

    @Test(timeout = 10000) public void readerCannotSwallowFailFastOrRecollectItsInput() {
        checkSwallowedFailure("FAIL_FAST", null);
        checkSwallowedFailure("COLLECT_DIRTY", MANAGED);
    }

    private void checkSwallowedFailure(String policy, TransformerRuntime runtime) {
        JobContainer job = new JobContainer(config(policy));
        job.setTransformerRuntime(runtime);
        AtomicInteger sends = new AtomicInteger();
        job.addConsumerTransformer(plugin(row -> {
            sends.incrementAndGet();
            throw new IllegalArgumentException(PRIVATE);
        }));
        job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
            @Override public void startRead(RecordSender sender) {
                Record record = sender.createRecord();
                record.addColumn(new StringColumn(PRIVATE));
                // Simulate an old reader that catches all failures, tries to log raw input and continues.
                for (int attempt = 0; attempt < 2; attempt++) {
                    try {
                        sender.sendToWriter(record);
                    } catch (RuntimeException failure) {
                        try {
                            getTaskPluginCollector().collectDirtyRecord(record, failure, PRIVATE);
                        } catch (RuntimeException ignored) {}
                    }
                }
            }
        });
        AtomicInteger writes = new AtomicInteger();
        job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
            @Override public void startWrite(RecordReceiver receiver) {
                while (receiver.getFromReader() != null) writes.incrementAndGet();
            }
        });
        job.start();
        Communication result = job.getJobCommunication();
        assertEquals(State.FAILED, result.getState());
        assertEquals(1, sends.get());
        assertEquals(0, writes.get());
        assertEquals(1L, result.getLongCounter(CommunicationTool.TRANSFORMER_FAILED_RECORDS).longValue());
        assertEquals(0L, result.getTotalErrorRecords());
        assertNotNull(result.getThrowable());
        assertNull(result.getThrowable().getCause());
        assertFalse(result.getThrowable().toString().contains(PRIVATE));
    }

    @Test public void managedDirtyCollectorNeverForwardsMessagesOrRowContents() {
        for (PluginType side : List.of(PluginType.READER, PluginType.WRITER)) {
            Communication result = new Communication();
            var collector = new SafeTaskPluginCollector(result, side, null);
            collector.collectMessage("reason", PRIVATE);
            DefaultRecord row = new DefaultRecord();
            row.addColumn(new StringColumn(PRIVATE));
            try {
                collector.collectDirtyRecord(row, new IllegalArgumentException(PRIVATE), PRIVATE);
                fail();
            } catch (IllegalStateException rejected) {
                assertFalse(rejected.toString().contains(PRIVATE));
                assertNull(rejected.getCause());
            }
            assertEquals(State.FAILED, result.getState());
            assertEquals(1L, result.getTotalErrorRecords());
            assertTrue(result.getMessage().isEmpty());
        }
    }

    @Test(timeout = 5000) public void expandedRecordFailsBeforeBuffering() {
        MemoryChannel channel = new MemoryChannel();
        Communication result = new Communication();
        channel.setCommunication(result);
        Transformer expand = plugin(row -> new DefaultRecord() {
            @Override public int getMemorySize() { return channel.getByteCapacity() + 1; }
        });
        var steps = TransformerUtil.buildTransformerInfo(config("FAIL_FAST"), List.of(expand), MANAGED);
        var sender = new BufferedRecordTransformerExchanger(channel, result, null, steps);
        sender.setTransformerRuntime(MANAGED);
        Record row = sender.createRecord();
        row.addColumn(new StringColumn(PRIVATE));
        try {
            sender.sendToWriter(row);
            fail();
        } catch (IllegalStateException expected) {
            assertFalse(expected.toString().contains(PRIVATE));
        }
        assertEquals(State.FAILED, result.getState());
        assertTrue(channel.isEmpty());
    }

    @Test public void invalidPolicyCannotSilentlyFallBackToDirtyCollection() {
        try {
            TransformerUtil.buildTransformerInfo(config(PRIVATE), List.of(plugin(row -> row)));
            fail();
        } catch (IllegalStateException rejected) {
            assertFalse(rejected.toString().contains(PRIVATE));
            assertNull(rejected.getCause());
        }
    }

    @Test public void samplesAtChannelEntrySeeOnlyTheCompletedChain() {
        List<String> events = new ArrayList<>();
        Transformer append = new Transformer() {
            @Override public Record evaluate(Record row, Object... params) {
                int i = (Integer) params[0];
                events.add((String) params[1]);
                row.setColumn(i, new StringColumn(row.getColumn(i).asString() + params[1]));
                return row;
            }
        };
        append.setTransformerName("dx_append");
        Configuration config = Configuration.newDefault();
        List<Map<String, Object>> list = new ArrayList<>();
        for (String value : List.of("B0", "B1", "P0", "P1")) {
            list.add(Map.of("name", "dx_append", "parameter", Map.of("columnIndex", list.size() % 2,
                    "paras", List.of(value)), "failurePolicy", "FAIL_FAST"));
        }
        config.set("transformer", list);
        var steps = TransformerUtil.buildTransformerInfo(config, List.of(append), MANAGED);
        MemoryChannel channel = new MemoryChannel() {
            @Override protected void doPushAll(Collection<Record> rows) {
                for (Record row : rows) {
                    assertEquals("xB0P0", row.getColumn(0).asString());
                    assertEquals("yB1P1", row.getColumn(1).asString());
                    events.add("buffered");
                }
                super.doPushAll(rows);
            }
        };
        var sender = new BufferedRecordTransformerExchanger(channel, channel.getCommunication(), null, steps);
        sender.setTransformerRuntime(MANAGED);
        Record original = sender.createRecord();
        original.addColumn(new StringColumn("x"));
        original.addColumn(new StringColumn("y"));
        sender.sendToWriter(original);
        sender.flush();
        Record received = channel.pull();
        assertEquals("xB0P0", received.getColumn(0).asString());
        assertEquals("yB1P1", received.getColumn(1).asString());
        assertEquals("x", original.getColumn(0).asString());
        assertEquals(List.of("B0", "B1", "P0", "P1", "buffered"), events);
    }

    @Test(timeout = 10000) public void validationRejectsRevokedRowsAlreadyInChannel() {
        JobContainer job = new JobContainer(config("FAIL_FAST"));
        AtomicInteger invoked = new AtomicInteger();
        AtomicInteger delivered = new AtomicInteger();
        CountDownLatch buffered = new CountDownLatch(1);
        AtomicBoolean allowed = new AtomicBoolean(true);
        job.addConsumerTransformer(plugin(row -> {
            invoked.incrementAndGet();
            row.setColumn(0, new StringColumn("processed"));
            return row;
        }));
        job.setTransformerRuntime(MANAGED);
        job.setRecordGuard(row -> {
            if (!allowed.get()) throw new IllegalStateException(PRIVATE);
        });
        job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
            @Override public void startRead(RecordSender sender) {
                Record row = sender.createRecord();
                row.addColumn(new StringColumn(PRIVATE));
                sender.sendToWriter(row);
                sender.flush();
                allowed.set(false);
                buffered.countDown();
            }
        });
        job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
            @Override public void startWrite(RecordReceiver receiver) {
                try {
                    if (!buffered.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("timeout");
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
                while (receiver.getFromReader() != null) delivered.incrementAndGet();
            }
        });
        job.start();
        assertEquals(State.FAILED, job.getJobCommunication().getState());
        assertEquals("Output validation failed", job.getJobCommunication().getThrowable().getMessage());
        assertEquals(1, invoked.get());
        assertEquals(0, delivered.get());
    }

    @Test(timeout = 10000) public void packagedAesRunsBeforeChannelAndExpansionHonorsByteBudget() throws Exception {
        Path path = Path.of("../job-plugins/transformer/aes_str/target/aggregation/plugin/transformer/aes_str");
        org.junit.Assume.assumeTrue(Files.isRegularFile(path.resolve("transformer.json")));
        PluginRuntimeResolvers.install((type, name) -> new ResolvedPlugin(type, name, path, "channel-test"));
        byte[] key = new byte[16];
        Cipher cipher = Cipher.getInstance("AES/ECB/PKCS5Padding");
        cipher.init(Cipher.ENCRYPT_MODE, new SecretKeySpec(key, "AES"));
        String expected = Base64.getEncoder().encodeToString(cipher.doFinal("abc".getBytes(StandardCharsets.UTF_8)));
        AtomicInteger calls = new AtomicInteger();
        var runtime = new TransformerRuntime() {
            @Override public boolean suppressDirtyRecords() { return true; }
            @Override public void bind(int ordinal, com.jdragon.aggregation.core.transformer.TransformerExecution step) {
                if (ordinal == 1) step.getFinalParas()[1] = Base64.getEncoder().encodeToString(key);
            }
            @Override public void afterStep(int ordinal, Record row) {
                if (ordinal == 1) calls.incrementAndGet();
            }
        };
        Configuration config = Configuration.from("""
                {"transformer":[
                  {"name":"dx_substr","parameter":{"columnIndex":0,"paras":["1","3"]}},
                  {"name":"aes_str","failurePolicy":"FAIL_FAST",
                    "parameter":{"columnIndex":0,"paras":["placeholder","encrypt"]}}]}
                """);
        var originalRow = new DefaultRecord();
        originalRow.addColumn(new StringColumn(" abc "));
        try (PluginRuntimeSession ignored = PluginRuntimeSession.open()) {
            var steps = TransformerUtil.buildTransformerInfo(config, List.of(), runtime);
            for (boolean limited : List.of(false, true)) {
                MemoryChannel channel = new MemoryChannel() {
                    { if (limited) byteCapacity = originalRow.getMemorySize(); }
                    @Override protected void doPushAll(Collection<Record> rows) {
                        for (Record row : rows) assertTrue(expected.equals(row.getColumn(0).asString()));
                        super.doPushAll(rows);
                    }
                };
                var sender = new BufferedRecordTransformerExchanger(channel, channel.getCommunication(), null, steps);
                sender.setTransformerRuntime(runtime);
                try {
                    sender.sendToWriter(originalRow);
                    sender.flush();
                    assertFalse(limited);
                    assertTrue(expected.equals(channel.pull().getColumn(0).asString()));
                } catch (IllegalStateException rejected) {
                    assertTrue(limited);
                    assertTrue(channel.isEmpty());
                    assertEquals("Transformed record exceeds channel capacity", rejected.getMessage());
                }
                assertTrue(" abc ".equals(originalRow.getColumn(0).asString()));
            }
        }
        assertEquals(2, calls.get());
    }
}
