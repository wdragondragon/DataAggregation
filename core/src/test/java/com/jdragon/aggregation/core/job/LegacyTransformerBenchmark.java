package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.RecordReceiver;
import com.jdragon.aggregation.core.plugin.RecordSender;
import com.jdragon.aggregation.core.plugin.spi.Reader;
import com.jdragon.aggregation.core.plugin.spi.Writer;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;

import java.nio.file.Files;
import java.util.Arrays;
import java.util.Locale;
import java.util.concurrent.atomic.AtomicInteger;

/** Same standalone, business-only JobContainer on the original and current Core class paths. */
public final class LegacyTransformerBenchmark {
    private LegacyTransformerBenchmark() {}

    public static void main(String[] args) throws Exception {
        String previous = SystemConstants.CORE_CONFIG;
        var configuration = Files.createTempFile("legacy-transformer-benchmark", ".json");
        try {
            SystemConstants.CORE_CONFIG = Files.writeString(configuration, "{}").toString();
            int rows = Integer.getInteger("benchmark.rows", 1_000_000);
            run(100_000);
            double[] samples = new double[5];
            for (int i = 0; i < samples.length; i++) samples[i] = run(rows);
            System.out.println("NORMAL samplesSeconds=" + Arrays.toString(samples));
            Arrays.sort(samples);
            System.out.printf(Locale.ROOT, "NORMAL rows=%d medianSeconds=%.3f medianRowsPerSecond=%.0f%n",
                    rows, samples[2], rows / samples[2]);
        } finally {
            SystemConstants.CORE_CONFIG = previous;
            Files.deleteIfExists(configuration);
        }
    }

    private static double run(int rows) {
        Configuration config = Configuration.from("""
                {"core":{"plugin":{"reporter":[]},"container":{"taskGroup":{"reportInterval":10000,"sleepInterval":5}}},
                 "reader":{"type":"synthetic","config":{}},"writer":{"type":"counter","config":{}},
                 "transformer":[{"name":"dx_substr","parameter":{"columnIndex":0,"paras":["1","10"]}}]}
                """);
        var job = new JobContainer(config);
        var written = new AtomicInteger();
        job.addConsumerPlugin(PluginType.READER, new Reader.Job() {
            @Override public void startRead(RecordSender sender) {
                for (int i = 0; i < rows; i++) {
                    Record row = sender.createRecord();
                    for (int j = 0; j < 5; j++) row.addColumn(new StringColumn("01234567890"));
                    sender.sendToWriter(row);
                }
            }
        });
        job.addConsumerPlugin(PluginType.WRITER, new Writer.Job() {
            @Override public void startWrite(RecordReceiver receiver) {
                for (Record row; (row = receiver.getFromReader()) != null; ) {
                    if (!"1234567890".equals(row.getColumn(0).asString())) throw new IllegalStateException("Wrong output");
                    written.incrementAndGet();
                }
            }
        });
        long start = System.nanoTime();
        job.start();
        double elapsed = (System.nanoTime() - start) / 1e9;
        if (job.getJobCommunication().getState() != State.SUCCEEDED || written.get() != rows) {
            throw new IllegalStateException("Incomplete benchmark run");
        }
        return elapsed;
    }
}
