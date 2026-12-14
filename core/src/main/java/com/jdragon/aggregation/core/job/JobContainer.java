package com.jdragon.aggregation.core.job;

import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.commons.statistics.VMInfo;
import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.Key;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.AbstractJobPlugin;
import com.jdragon.aggregation.core.plugin.CustomPluginCreator;
import com.jdragon.aggregation.core.plugin.RecordGuard;
import com.jdragon.aggregation.core.plugin.TaskPluginCollector;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.plugin.spi.reporter.JobPointReporter;
import com.jdragon.aggregation.core.plugin.PluginType;
import com.jdragon.aggregation.core.plugin.spi.collector.AbstractTaskPluginCollector;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.statistics.communication.CommunicationTool;
import com.jdragon.aggregation.core.taskgroup.runner.AbstractRunner;
import com.jdragon.aggregation.core.taskgroup.runner.ReaderRunner;
import com.jdragon.aggregation.core.taskgroup.runner.WriterRunner;
import com.jdragon.aggregation.core.transformer.ParamsKey;
import com.jdragon.aggregation.core.transformer.TransformerExecution;
import com.jdragon.aggregation.core.transformer.TransformerFailurePolicy;
import com.jdragon.aggregation.core.transformer.TransformerRuntime;
import com.jdragon.aggregation.core.transport.channel.Channel;
import com.jdragon.aggregation.core.transport.channel.memory.MemoryChannel;
import com.jdragon.aggregation.core.transport.exchanger.BufferedRecordExchanger;
import com.jdragon.aggregation.core.transport.exchanger.BufferedRecordTransformerExchanger;
import com.jdragon.aggregation.core.util.MdcTaskDecorator;
import com.jdragon.aggregation.core.utils.*;
import com.jdragon.aggregation.pluginloader.ClassLoaderSwapper;
import com.jdragon.aggregation.pluginloader.PluginClassLoaderCloseable;
import com.jdragon.aggregation.pluginloader.runtime.PluginRuntimeSession;
import com.jdragon.aggregation.pluginloader.constant.SystemConstants;
import com.jdragon.aggregation.pluginloader.type.IPluginType;
import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.StringUtils;

import java.io.File;
import java.text.SimpleDateFormat;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

@Getter
@Slf4j
public class JobContainer {

    private final Configuration configuration;

    private final JobPointReporter jobPointReporter;

    private AbstractJobPlugin readerJobPlugin;

    private AbstractJobPlugin writerJobPlugin;

    private final Map<IPluginType, CustomPluginCreator> customJobPlugins = new HashMap<>();

    private final List<Transformer> customTransformers = new LinkedList<>();

    private long startTime;

    private long endTime;

    private Thread readerThread;

    private Thread writerThread;

    private Thread reporterThread;

    private AbstractRunner readerRunner;

    private AbstractRunner writerRunner;

    private volatile Communication jobCommunication;

    private final AtomicBoolean cancellationRequested = new AtomicBoolean(false);

    private PluginRuntimeSession pluginRuntimeSession;

    private final Map<String, Object> runContext = new HashMap<>();
    private RecordGuard recordGuard;
    private TransformerRuntime transformerRuntime;

    public void setRecordGuard(RecordGuard guard) { this.recordGuard = guard; }
    public void setTransformerRuntime(TransformerRuntime runtime) { this.transformerRuntime = runtime; }

    public static void main(String[] args) {
        Configuration configuration = Configuration.from(new File("C:\\dev\\ideaProject\\DataAggregation\\core\\src\\main\\resources\\kafkareader.json"));
        JobContainer container = new JobContainer(configuration);
        container.start();
    }

    public JobContainer(Configuration configuration) {
        this.configuration = configuration.merge(Configuration.from(new File(SystemConstants.CORE_CONFIG)), false);
        this.jobPointReporter = new JobPointReporter(this.configuration, this.runContext);
    }

    public void setRunContext(String key, Object value) {
        this.runContext.put(key, value);
    }

    public void start() {
        if (cancellationRequested.get()) {
            throw new IllegalStateException("JobContainer was cancelled before start");
        }
        pluginRuntimeSession = PluginRuntimeSession.open();
        try {
            Long jobId = (Long) this.runContext.getOrDefault("jobId", 1L);
            this.configuration.set("jobId", jobId);
            this.jobPointReporter.loadReporter(this.configuration);

            startTime = System.currentTimeMillis();

            if (transformerRuntime == null) {
                log.info("start job from configuration: \n{}", filterSensitiveConfiguration(configuration.clone()).beautify());
            } else {
                log.info("start job with transformer runtime");
            }
            // 初始化全局channel 和 communication
            Communication jobCommunication = new Communication();
            this.jobCommunication = jobCommunication;
            jobCommunication.setTimestamp(startTime);
            Channel channel = new MemoryChannel();
            channel.setCommunication(jobCommunication);

            jobPointReporter.setTrackCommunication(jobCommunication);
            jobPointReporter.recovery();
            // 启动上报线程
            reporterThread = MdcTaskDecorator.newThread(pluginRuntimeSession.bind(jobPointReporter),
                    String.format("DataAggregation-Thread-reporter-%d", jobId));
            reporterThread.start();

            try {
                // 启动作业
                this.startJob(configuration, channel, jobCommunication, jobPointReporter);
                // 持续输出作业状态
                this.holdDoStat(jobCommunication, configuration);
            } catch (LinkageError failure) {
                if (transformerRuntime != null && transformerRuntime.suppressDirtyRecords()) {
                    throw jobCommunication.failSafely("Job execution failed");
                }
                throw failure;
            } catch (RuntimeException e) {
                if (cancellationRequested.get()) {
                    if (jobCommunication.getThrowable() == null) {
                        jobCommunication.setThrowable(new InterruptedException("JobContainer cancelled"));
                    }
                    jobCommunication.setState(State.KILLED);
                    return;
                }
                if (transformerRuntime != null && transformerRuntime.suppressDirtyRecords()) {
                    throw jobCommunication.failSafely("Job execution failed");
                }
                log.error("", e);
                if (jobCommunication.getThrowable() == null) {
                    jobCommunication.setThrowable(e);
                }
                jobCommunication.setState(State.FAILED);
                if (!(e instanceof AggregationException)
                        || !(e.getCause() instanceof InterruptedException)) {
                    throw e;
                }
            } finally {
                // Any abrupt exit must make the reporter observe a terminal state.
                if (!jobCommunication.isFinished()) {
                    jobCommunication.setState(State.FAILED);
                }
                // 最后一次上报作业运行状态
                jobPointReporter.openReport().report();
                if (readerThread != null && readerThread.isAlive()) {
                    readerThread.interrupt();
                }
                if (writerThread != null && writerThread.isAlive()) {
                    writerThread.interrupt();
                }
                //最后打印cpu的平均消耗，GC的统计
                endTime = System.currentTimeMillis();
                long totalCosts = (endTime - startTime) / 1000;
                SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss");
                log.info("任务运行结束==>开始时间：{} | 结束时间：{} | 耗时：{}s | 任务状态：{}",
                        dateFormat.format(new Date(startTime)), dateFormat.format(new Date()), totalCosts,
                        jobCommunication.getState());
                VMInfo vmInfo = VMInfo.getVmInfo();
                if (vmInfo != null) {
                    vmInfo.getDelta(false);
                    log.info(vmInfo.totalString());
                }
            }
        } finally {
            if (pluginRuntimeSession != null) {
                Map<String, String> pluginRevisions = pluginRuntimeSession.revisions();
                runContext.put("pluginRevisions", pluginRevisions);
                pluginRuntimeSession.closeAfterThreads(readerThread, writerThread, reporterThread);
                pluginRuntimeSession = null;
            }
        }
    }

    public void cancel() {
        if (!cancellationRequested.compareAndSet(false, true)) {
            return;
        }
        Communication communication = jobCommunication;
        if (communication != null) {
            synchronized (communication) {
                if (!communication.isFinished()) {
                    communication.setThrowable(new InterruptedException("JobContainer cancelled"));
                    communication.setState(State.KILLED);
                }
            }
        }
        destroyRunner(readerRunner);
        destroyRunner(writerRunner);
        interrupt(readerThread);
        interrupt(writerThread);
        interrupt(reporterThread);
    }

    private void startJob(Configuration configuration, Channel channel,
                          Communication jobCommunication, JobPointReporter jobPointReporter) {
        long jobId = configuration.getLong("jobId", 1);
        Configuration reader = configuration.getConfiguration("reader");
        String readerType = reader.getString("type");
        Configuration readerConfiguration = reader.getConfiguration("config");

        Configuration writer = configuration.getConfiguration("writer");
        String writerType = writer.getString("type");
        Configuration writerConfiguration = writer.getConfiguration("config");

        String taskCollectorClass = configuration.getString(Key.COLLECTOR_CLASS,
                "com.jdragon.aggregation.core.plugin.StdoutPluginCollector");

        List<TransformerExecution> transformerExecutions;
        try {
            transformerExecutions = TransformerUtil.buildTransformerInfo(configuration, customTransformers, transformerRuntime);
        } catch (Exception e) {
            throw AggregationException.asException(FrameworkErrorCode.RUNTIME_ERROR, "transformer init error " + e.getMessage(), e);
        }

        try {
            readerJobPlugin = initJobPlugin(PluginType.READER, readerType, readerConfiguration, writerConfiguration);
        } catch (Exception e) {
            throw AggregationException.asException(FrameworkErrorCode.RUNTIME_ERROR, "reader job plugin init error " + e.getMessage(), e);
        }
        try {
            writerJobPlugin = initJobPlugin(PluginType.WRITER, writerType, writerConfiguration, readerConfiguration);
        } catch (Exception e) {
            throw AggregationException.asException(FrameworkErrorCode.RUNTIME_ERROR, "writer job plugin init error " + e.getMessage(), e);
        }

        readerThread = initExecThread(jobId, readerJobPlugin, transformerExecutions, taskCollectorClass, jobCommunication, channel, jobPointReporter);
        writerThread = initExecThread(jobId, writerJobPlugin, transformerExecutions, taskCollectorClass, jobCommunication, channel, jobPointReporter);

        jobCommunication.setState(State.RUNNING);

        // 先确保执行init成功，再执行start
        ClassLoaderSwapper classLoaderSwapper = ClassLoaderSwapper.newCurrentThreadClassLoaderSwapper();
        classLoaderSwapper.setCurrentThreadClassLoader(writerJobPlugin.getClassLoader());
        try {
            log.info("job writer init start");
            writerJobPlugin.init();
            log.info("job writer init end");
        } catch (Throwable e) {
            jobCommunication.setState(State.FAILED);
            throw AggregationException.asException(FrameworkErrorCode.RUNTIME_ERROR, "job writer init error " + e.getMessage(), e);
        } finally {
            classLoaderSwapper.restoreCurrentThreadClassLoader();
        }

        classLoaderSwapper.setCurrentThreadClassLoader(readerJobPlugin.getClassLoader());
        try {
            log.info("job reader init start");
            readerJobPlugin.init();
            log.info("job reader init end");
        } catch (Throwable e) {
            jobCommunication.setState(State.FAILED);
            throw AggregationException.asException(FrameworkErrorCode.RUNTIME_ERROR, "job reader init error " + e.getMessage(), e);
        } finally {
            classLoaderSwapper.restoreCurrentThreadClassLoader();
        }
        log.info("plugin init finish");

        writerThread.start();
        // reader没有起来，writer不可能结束
        if (!writerThread.isAlive() || jobCommunication.getState() == State.FAILED) {
            throw AggregationException.asException(
                    FrameworkErrorCode.RUNTIME_ERROR,
                    jobCommunication.getThrowable());
        }
        readerThread.start();
        // 这里reader可能很快结束
        if (!readerThread.isAlive() && jobCommunication.getState() == State.FAILED) {
            // 这里有可能出现Reader线上启动即挂情况 对于这类情况 需要立刻抛出异常
            throw AggregationException.asException(
                    FrameworkErrorCode.RUNTIME_ERROR,
                    jobCommunication.getThrowable());
        }
    }

    public void addConsumerPlugin(IPluginType type, CustomPluginCreator customPluginCreator) {
        customJobPlugins.put(type, customPluginCreator);
    }

    public void addConsumerPlugin(IPluginType type, AbstractJobPlugin plugin) {
        customJobPlugins.put(type, (configuration, peerConfig) -> plugin);
    }

    public void addConsumerTransformer(Transformer transformer) {
        customTransformers.add(transformer);
    }

    private AbstractJobPlugin initJobPlugin(PluginType pluginType, String pluginName,
                                            Configuration configuration, Configuration peerConfiguration) {
        AbstractJobPlugin jobPlugin;
        if (customJobPlugins.containsKey(pluginType)) {
            jobPlugin = customJobPlugins.get(pluginType).createJobPlugin(configuration, peerConfiguration);

            if (jobPlugin.getClassLoader() == null) {
                jobPlugin.setClassLoader(Thread.currentThread().getContextClassLoader());
            }
            jobPlugin.setPluginType(pluginType);
        } else {
            try (PluginClassLoaderCloseable classLoaderSwapper = PluginClassLoaderCloseable.newCurrentThreadClassLoaderSwapper(pluginType, pluginName + pluginType.getName())) {
                jobPlugin = classLoaderSwapper.loadPlugin();
            }
        }
        jobPlugin.setPluginJobConf(configuration);
        jobPlugin.setPeerPluginJobConf(peerConfiguration);
        return jobPlugin;
    }

    private Thread initExecThread(long jobId, AbstractJobPlugin jobPlugin,
                                  List<TransformerExecution> steps, String taskCollectorClass,
                                  Communication jobCommunication, Channel channel, JobPointReporter jobPointReporter) {
        IPluginType pluginType = jobPlugin.getPluginType();
        Configuration configuration = jobPlugin.getPluginJobConf();
        boolean suppress = transformerRuntime != null && transformerRuntime.suppressDirtyRecords();
        boolean failFast = steps.stream().anyMatch(s -> s.getFailurePolicy() == TransformerFailurePolicy.FAIL_FAST);
        TaskPluginCollector pluginCollector = suppress ? null : ClassUtil.instantiate(
                taskCollectorClass, AbstractTaskPluginCollector.class, configuration, jobCommunication, pluginType);
        if (suppress || failFast) {
            pluginCollector = new SafeTaskPluginCollector(jobCommunication, pluginType, pluginCollector);
        }
        jobPlugin.setTaskPluginCollector(pluginCollector);
        jobPlugin.setJobPointReporter(jobPointReporter);

        AbstractRunner runner;
        if (pluginType == PluginType.READER) {
            ReaderRunner readerRunner = new ReaderRunner(jobPlugin);
            BufferedRecordTransformerExchanger sender = new BufferedRecordTransformerExchanger(channel, jobCommunication, pluginCollector, steps);
            sender.setTransformerRuntime(transformerRuntime);
            readerRunner.setRecordSender(sender);
            this.readerRunner = readerRunner;
            runner = readerRunner;
        } else {
            WriterRunner writerRunner = new WriterRunner(jobPlugin);
            writerRunner.setRecordReceiver(new BufferedRecordExchanger(channel) {
                @Override public com.jdragon.aggregation.commons.element.Record getFromReader() {
                    com.jdragon.aggregation.commons.element.Record row = super.getFromReader();
                    if ((suppress || failFast) && jobCommunication.getState() == State.FAILED) {
                        throw new IllegalStateException("Job already failed");
                    }
                    if (row != null && recordGuard != null) {
                        try {
                            recordGuard.validate(row);
                        } catch (RuntimeException | LinkageError failure) {
                            throw jobCommunication.failSafely("Output validation failed");
                        }
                    }
                    return row;
                }
            });
            this.writerRunner = writerRunner;
            runner = writerRunner;
        }
        runner.setJobId(jobId);
        runner.setRunnerCommunication(jobCommunication);
        runner.setSuppressDirtyRecords(suppress);
        Runnable runtimeBoundRunner = pluginRuntimeSession == null ? runner : pluginRuntimeSession.bind(runner);
        Thread runThread = MdcTaskDecorator.newThread(runtimeBoundRunner,
                String.format("DataAggregation-Thread-%s-%d", pluginType.getName(), jobId));
        runThread.setContextClassLoader(jobPlugin.getClassLoader());
        return runThread;
    }

    private void holdDoStat(Communication jobCommunication, Configuration configuration) {
        long reportIntervalInMillSec = configuration.getLong("core.container.taskGroup.reportInterval", 10000);
        int sleepIntervalInMillSec = configuration.getInt("core.container.taskGroup.sleepInterval", 100);
        long lastReportTimeStamp = 0;
        Communication lastTaskGroupContainerCommunication = new Communication();
        try {
            while (true) {
                if (jobCommunication.isFinished()) {
                    reportTaskGroupCommunication(lastTaskGroupContainerCommunication, jobCommunication);
                    log.info("completed it's job. status is {}", jobCommunication.getState());
                    break;
                }
                // 5.如果当前时间已经超出汇报时间的interval，那么我们需要马上汇报
                long now = System.currentTimeMillis();
                if (now - lastReportTimeStamp > reportIntervalInMillSec) {
                    lastTaskGroupContainerCommunication = reportTaskGroupCommunication(
                            lastTaskGroupContainerCommunication, jobCommunication);
                    lastReportTimeStamp = now;
                    jobPointReporter.openReport().report();
                }

                Thread.sleep(sleepIntervalInMillSec);
            }
        } catch (Throwable e) {
            if (cancellationRequested.get()) {
                if (!jobCommunication.isFinished()) {
                    jobCommunication.setState(State.KILLED);
                }
                return;
            }
            if (jobCommunication.getThrowable() == null) {
                jobCommunication.setThrowable(e);
            }
            jobCommunication.setState(State.FAILED);
            log.info(CommunicationTool.Stringify.getSnapshot(jobCommunication));
            throw AggregationException.asException(
                    FrameworkErrorCode.RUNTIME_ERROR, e);
        }
    }

    private void destroyRunner(AbstractRunner runner) {
        if (runner == null) {
            return;
        }
        try {
            runner.destroy();
        } catch (Throwable failure) {
            log.debug("Job plugin destroy failed during cancellation", failure);
        }
    }

    private void interrupt(Thread thread) {
        if (thread != null && thread.isAlive()) {
            thread.interrupt();
        }
    }

    private Communication reportTaskGroupCommunication(Communication lastTaskGroupContainerCommunication, Communication nowCommunication) {
        Communication nowTaskGroupContainerCommunication = nowCommunication.clone();
        nowTaskGroupContainerCommunication.setTimestamp(System.currentTimeMillis());
        Communication reportCommunication = CommunicationTool.getReportCommunication(nowTaskGroupContainerCommunication,
                lastTaskGroupContainerCommunication);
        log.info(CommunicationTool.Stringify.getSnapshot(reportCommunication));
        return reportCommunication;
    }

    public static Configuration filterSensitiveConfiguration(Configuration configuration) {
        // Positional plugin arguments and scripts can contain credentials even when
        // their paths have no sensitive names. Print the operation and column only.
        if (configuration.get(ParamsKey.JOB_TRANSFORMER) instanceof List<?> steps) {
            List<Map<String, Object>> descriptions = new ArrayList<>(steps.size());
            for (Object step : steps) {
                Map<String, Object> description = new LinkedHashMap<>();
                if (step instanceof Map<?, ?> entry) {
                    if (entry.get("name") instanceof String name) description.put("name", name);
                    if (entry.get("parameter") instanceof Map<?, ?> parameters
                            && parameters.get("columnIndex") instanceof Number index) {
                        description.put("parameter", Map.of("columnIndex", index));
                    }
                }
                descriptions.add(description);
            }
            configuration.set(ParamsKey.JOB_TRANSFORMER, descriptions);
        }
        Set<String> keys = configuration.getKeys();
        for (final String key : keys) {
            boolean isSensitive = StringUtils.endsWithIgnoreCase(key, "password")
                    || StringUtils.endsWithIgnoreCase(key, "accessKey");
            if (isSensitive && configuration.get(key) instanceof String) {
                configuration.set(key, configuration.getString(key).replaceAll(".", "*"));
            }
        }
        return configuration;
    }
}
