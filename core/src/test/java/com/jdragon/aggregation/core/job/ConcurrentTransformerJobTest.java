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
import com.jdragon.aggregation.core.transformer.TransformerExecution;
import com.jdragon.aggregation.core.transformer.TransformerRegistry;
import com.jdragon.aggregation.core.transformer.TransformerRuntime;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeResolvers;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeSession;
import com.jdragon.aggregation.pluginloader.runtime.ResolvedPlugin;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import javax.crypto.Cipher;
import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

public class ConcurrentTransformerJobTest {
    @Rule public TemporaryFolder temporary = new TemporaryFolder();
    private static final List<String> INPUTS = List.of("中文🚀", "  ", "", "café", "字段");
    private static final int ROWS = 40;
    private static final Map<String, Object> OPTIONS = Map.of(
            "blankValuePolicy", "TRANSFORM", "charset", "UTF-8", "shortValuePolicy", "MASK");

    @Test(timeout = 30000)
    public void ordinaryAndManagedJobsIsolateKeysCharsetsInstancesAndSessions() throws Exception {
        Path plugin = Path.of("../job-plugins/transformer/des_str/target/aggregation/plugin/transformer/des_str");
        org.junit.Assume.assumeTrue("Package des_str before this integration test",
                Files.isRegularFile(plugin.resolve("transformer.json")));
        String previous = SystemConstants.CORE_CONFIG;
        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            SystemConstants.CORE_CONFIG = Files.writeString(temporary.newFile().toPath(), "{}").toString();
            PluginRuntimeResolvers.install((type, name) -> new ResolvedPlugin(type, name, plugin, "shared-des"));
            CyclicBarrier bothReady = new CyclicBarrier(2);
            JobRun ordinary = new JobRun(false, bothReady);
            JobRun managed = new JobRun(true, bothReady);
            Future<?> plain = workers.submit(ordinary::execute);
            Future<?> protectedJob = workers.submit(managed::execute);
            plain.get(20, TimeUnit.SECONDS);
            protectedJob.get(20, TimeUnit.SECONDS);
            assertNotSame(ordinary.session, managed.session);
            assertNotSame(ordinary.plugin, managed.plugin);
            assertSame(ordinary.plugin.getClass(), managed.plugin.getClass());
            assertSame(managed.binding.getTransformer(), managed.plugin);
            assertEquals(OPTIONS, managed.binding.getTContext());
            assertNull(ordinary.binding);
            assertNull(PluginRuntimeSession.current());
        } finally {
            workers.shutdownNow();
            SystemConstants.CORE_CONFIG = previous;
            PluginRuntimeResolvers.reset();
        }
    }

    private static final class JobRun {
        private final JobContainer job;
        private final List<String> expected = new ArrayList<>();
        private final List<String> received = new ArrayList<>();
        private volatile PluginRuntimeSession session;
        private volatile PluginRuntimeSession writerSession;
        private volatile Transformer plugin;
        private volatile TransformerExecution binding;

        JobRun(boolean managed, CyclicBarrier bothReady) throws Exception {
            SecretKey key = KeyGenerator.getInstance("DES").generateKey();
            String encoded = Base64.getEncoder().encodeToString(key.getEncoded());
            Cipher cipher = Cipher.getInstance("DES/ECB/PKCS5Padding");
            cipher.init(Cipher.ENCRYPT_MODE, key);
            Charset charset = managed ? StandardCharsets.UTF_8 : Charset.defaultCharset();
            for (String input : INPUTS) {
                expected.add(!managed && input.isBlank() ? input
                        : Base64.getEncoder().encodeToString(cipher.doFinal(input.getBytes(charset))));
            }
            Configuration config = Configuration.from("""
                    {"core":{"plugin":{"reporter":[]},"container":{"taskGroup":{"sleepInterval":5}}},
                     "reader":{"type":"memory","config":{}},"writer":{"type":"counter","config":{}}}
                    """);
            Configuration step = Configuration.newDefault();
            step.set("name", "des_str");
            step.set("parameter.columnIndex", 0);
            step.set("parameter.paras", List.of(managed ? "[bound]" : encoded, "encrypt"));
            if (managed) {
                step.set("failurePolicy", "FAIL_FAST");
                step.set("parameter.context", OPTIONS);
            }
            config.set("transformer", List.of(step));
            job = new JobContainer(config);
            job.setRunContext("jobId", managed ? 202L : 101L);
            if (managed) job.setTransformerRuntime(new TransformerRuntime() {
                @Override public boolean suppressDirtyRecords() { return true; }
                @Override public void bind(int ordinal, TransformerExecution step) {
                    assertNull(binding);
                    binding = step;
                    step.getFinalParas()[1] = encoded;
                }
            });
            job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
                @Override public void startRead(RecordSender sender) {
                    session = PluginRuntimeSession.current();
                    plugin = TransformerRegistry.getTransformer("des_str").getTransformer();
                    ClassLoader readerLoader = Thread.currentThread().getContextClassLoader();
                    for (int i = 0; i < ROWS; i++) {
                        Record row = sender.createRecord();
                        row.addColumn(new StringColumn(INPUTS.get(i % INPUTS.size())));
                        try {
                            bothReady.await(10, TimeUnit.SECONDS);
                        } catch (Exception failure) {
                            throw new IllegalStateException("Readers failed to overlap", failure);
                        }
                        sender.sendToWriter(row);
                        assertSame(readerLoader, Thread.currentThread().getContextClassLoader());
                        assertSame(session, PluginRuntimeSession.current());
                    }
                }
            });
            job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
                @Override public void startWrite(RecordReceiver receiver) {
                    writerSession = PluginRuntimeSession.current();
                    for (Record row; (row = receiver.getFromReader()) != null; ) {
                        received.add(row.getColumn(0).asString());
                    }
                }
            });
        }

        void execute() {
            ClassLoader previous = Thread.currentThread().getContextClassLoader();
            job.start();
            assertEquals(State.SUCCEEDED, job.getJobCommunication().getState());
            assertNotNull(session);
            assertSame(session, writerSession);
            assertNull(job.getPluginRuntimeSession());
            assertNull(PluginRuntimeSession.current());
            assertSame(previous, Thread.currentThread().getContextClassLoader());
            assertEquals(ROWS, received.size());
            for (int i = 0; i < ROWS; i++) {
                assertTrue("Wrong ciphertext or blank policy at row " + i,
                        expected.get(i % INPUTS.size()).equals(received.get(i)));
            }
        }
    }
}
