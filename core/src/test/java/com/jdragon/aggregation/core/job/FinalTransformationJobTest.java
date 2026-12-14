package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.transformer.TransformerRuntime;
import com.jdragon.aggregation.core.plugin.RecordReceiver;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.spi.Reader;
import com.jdragon.aggregation.core.plugin.spi.Writer;
import com.jdragon.aggregation.core.transformer.TransformerExecution;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeResolvers;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeSession;
import com.jdragon.aggregation.pluginloader.runtime.ResolvedPlugin;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class FinalTransformationJobTest {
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

    @Test public void stepsRunInConfiguredOrderExactlyOnceBeforeValidationAndWriter() {
        run(12, List.of("dx_substr"));
    }

    /** Optional end-to-end Core benchmark using built plugin directories and synthetic data. */
    @Test public void packagedPlugins() {
        int count = Integer.getInteger("transformer.benchmark.rows", 0);
        if (count == 0) return;
        PluginRuntimeResolvers.install((type, name) -> new ResolvedPlugin(type, name,
                Path.of("../job-plugins/transformer", name, "target/aggregation/plugin/transformer", name), "bench"));
        run(count, List.of());
        run(count, List.of("date_mask"));
        run(count, java.util.Collections.nCopies(5, "date_mask"));
        run(count, List.of("aes_str"));
        run(count, List.of("date_mask", "aes_str", "string_cut", "SHA256_str", "MD5_str"));
    }

    private void run(int rows, List<String> codes) {
        Configuration config = Configuration.from("""
                {"core":{"plugin":{"reporter":[]},"container":{"taskGroup":{"reportInterval":10000,"sleepInterval":5}}},
                 "reader":{"type":"synthetic","config":{}},"writer":{"type":"counter","config":{}}}
                """);
        List<Map<String, Object>> steps = new ArrayList<>();
        steps.add(Map.of("name", "dx_substr", "parameter", Map.of("columnIndex", 0, "paras", List.of("1", "10"))));
        for (String code : codes) {
            List<String> args = switch (code) {
                case "dx_substr" -> List.of("1", "3");
                case "date_mask" -> List.of("show", "2", "0", "2");
                case "string_cut" -> List.of("save", "2", "2");
                case "aes_str" -> List.of("[provided at bind]", "encrypt");
                default -> List.of("");
            };
            steps.add(Map.of("name", code, "failurePolicy", "FAIL_FAST",
                    "parameter", Map.of("columnIndex", steps.size() - 1, "paras", args,
                            "context", Map.of("blankValuePolicy", "TRANSFORM", "charset", "UTF-8"))));
        }
        config.set("transformer", steps);
        JobContainer job = new JobContainer(config);
        AtomicInteger compiles = new AtomicInteger();
        AtomicInteger writes = new AtomicInteger();
        job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
            @Override public void startRead(RecordSender sender) {
                for (int i = 0; i < rows; i++) {
                    Record row = sender.createRecord();
                    for (int column = 0; column < 5; column++) row.addColumn(new StringColumn("01234567890"));
                    sender.sendToWriter(row);
                }
            }
        });
        AtomicInteger binds = new AtomicInteger();
        job.setTransformerRuntime(new TransformerRuntime() {
            @Override public void initialize() {
                assertNotNull(PluginRuntimeSession.current());
                compiles.incrementAndGet();
            }

            @Override public void bind(int ordinal, TransformerExecution step) {
                assertEquals(binds.getAndIncrement(), ordinal);
                if (step.getTransformerName().equals("aes_str")) {
                    step.getFinalParas()[1] = Base64.getEncoder().encodeToString(new byte[16]);
                }
            }

            @Override public void verify(int size) { assertEquals(steps.size(), size); }
            @Override public boolean suppressDirtyRecords() { return true; }
        });
        job.setRecordGuard(row -> {
            if (codes.contains("dx_substr")) assertEquals("234", row.getColumn(0).asString());
        });
        job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
            @Override public void startWrite(RecordReceiver receiver) {
                for (Record record; (record = receiver.getFromReader()) != null; ) {
                    if (writes.get() == 0) {
                        assertTrue("Cloned record size was lost", record.getByteSize() > 0);
                        String value = record.getColumn(0).asString();
                        if (codes.isEmpty()) assertEquals("1234567890", value);
                        else if (codes.contains("dx_substr")) assertEquals("234", value);
                        else for (int i = 0; i < codes.size(); i++) {
                            assertNotEquals(i == 0 ? "1234567890" : "01234567890", record.getColumn(i).asString());
                        }
                    }
                    writes.incrementAndGet();
                }
            }
        });
        var os = (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
        var collectors = ManagementFactory.getGarbageCollectorMXBeans();
        long gc = collectors.stream().mapToLong(b -> b.getCollectionTime()).sum();
        long gcCount = collectors.stream().mapToLong(b -> b.getCollectionCount()).sum();
        var heapPools = ManagementFactory.getMemoryPoolMXBeans().stream()
                .filter(pool -> pool.getType() == java.lang.management.MemoryType.HEAP).toList();
        heapPools.forEach(java.lang.management.MemoryPoolMXBean::resetPeakUsage);
        long cpu = os.getProcessCpuTime();
        long start = System.nanoTime();
        job.start();
        double elapsed = (System.nanoTime() - start) / 1e9;
        assertEquals(State.SUCCEEDED, job.getJobCommunication().getState());
        assertEquals(1, compiles.get());
        assertEquals(steps.size(), binds.get());
        assertFalse(config.toJSON().contains(Base64.getEncoder().encodeToString(new byte[16])));
        assertEquals(rows, writes.get());
        System.out.printf("CORE_BENCH %s rows=%d elapsed=%.2f rows/s=%.0f cpuSec=%.2f gc=%d gcMs=%d compiles=%d poolPeaksMiB=%d%n",
                codes, rows, elapsed, rows / elapsed, (os.getProcessCpuTime() - cpu) / 1e9,
                collectors.stream().mapToLong(b -> b.getCollectionCount()).sum() - gcCount,
                collectors.stream().mapToLong(b -> b.getCollectionTime()).sum() - gc, compiles.get(),
                heapPools.stream().mapToLong(pool -> pool.getPeakUsage().getUsed()).sum() / (1024 * 1024));
    }
}
