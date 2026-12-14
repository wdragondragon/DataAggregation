package com.jdragon.aggregation.core.taskgroup.runner;

import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.plugin.AbstractJobPlugin;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;

import java.util.concurrent.atomic.AtomicBoolean;


@Slf4j
@Data
public class AbstractRunner implements Runnable {
    private final AtomicBoolean destroyed = new AtomicBoolean(false);

    private AbstractJobPlugin plugin;

    private Configuration jobConf;

    private long jobId;

    private Communication runnerCommunication;
    private boolean suppressDirtyRecords;

    protected void failPlugin(String plugin, Throwable failure) {
        Communication communication = getRunnerCommunication();
        if (communication != null && communication.getState() == State.KILLED) return;
        if (communication != null && (suppressDirtyRecords || communication.getState() == State.FAILED)) {
            communication.failSafely(plugin + " execution failed");
            return;
        }
        log.error(plugin + " runner failed", failure);
        markFail(failure);
    }

    public AbstractRunner(AbstractJobPlugin plugin) {
        this.plugin = plugin;
    }

    public void setJobConf(Configuration jobConf) {
        this.jobConf = jobConf;
        this.plugin.setPluginJobConf(jobConf);
    }

    public void destroy() {
        if (this.plugin != null && destroyed.compareAndSet(false, true)) {
            this.plugin.destroy();
        }
    }

    private void mark(State state) {
        this.runnerCommunication.setState(state);
        log.info("runner mark status:{}", state);
    }

    public void markRun() {
        mark(State.RUNNING);
    }

    public void markSuccess() {
        if (this.runnerCommunication == null) {
            log.info("runner skip mark success because communication is null");
            return;
        }
        synchronized (this.runnerCommunication) {
            if (this.runnerCommunication.getState() == State.FAILED
                    || this.runnerCommunication.getState() == State.KILLED) {
                log.info("runner skip mark success because current status is {}", this.runnerCommunication.getState());
                return;
            }
            mark(State.SUCCEEDED);
        }
    }

    public void markFail(final Throwable throwable) {
        if (this.runnerCommunication == null) {
            log.info("runner skip mark fail because communication is null");
            return;
        }
        synchronized (this.runnerCommunication) {
            if (this.runnerCommunication.getState() == State.KILLED) {
                log.info("runner skip mark fail because current status is KILLED");
                return;
            }
            mark(State.FAILED);
            this.runnerCommunication.setTimestamp(System.currentTimeMillis());
            this.runnerCommunication.setThrowable(throwable);
        }
    }

    /**
     * When an object implementing interface <code>Runnable</code> is used
     * to create a thread, starting the thread causes the object's
     * <code>run</code> method to be called in that separately executing
     * thread.
     * <p>
     * The general contract of the method <code>run</code> is that it may
     * take any action whatsoever.
     *
     * @see Thread#run()
     */
    @Override
    public void run() {

    }
}
