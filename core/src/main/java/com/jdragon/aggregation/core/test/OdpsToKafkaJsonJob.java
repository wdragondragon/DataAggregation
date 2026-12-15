package com.jdragon.aggregation.core.test;

import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.job.JobContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;

public class OdpsToKafkaJsonJob {

    private static final Logger LOG = LoggerFactory.getLogger(OdpsToKafkaJsonJob.class);

    private static final String DEFAULT_CONFIG_PATH =
            "C:\\dev\\ideaProject\\cloud-parent-springboot3\\DataAggregation\\core\\src\\main\\resources\\odpsToKafka.json";

    public static void main(String[] args) {
        String configPath = resolveConfigPath(args);
        File configFile = new File(configPath);
        if (!configFile.exists()) {
            throw new IllegalArgumentException("odpsToKafka config file not found: " + configFile.getAbsolutePath());
        }

        LOG.info("start odps to kafka job with config: {}", configFile.getAbsolutePath());
        JobContainer container = new JobContainer(Configuration.from(configFile));
        container.start();
    }

    private static String resolveConfigPath(String[] args) {
        if (args != null && args.length > 0 && hasText(args[0])) {
            return args[0].trim();
        }
        String configured = System.getProperty("odps.to.kafka.config");
        if (hasText(configured)) {
            return configured.trim();
        }
        return DEFAULT_CONFIG_PATH;
    }

    private static boolean hasText(String value) {
        return value != null && value.trim().length() > 0;
    }
}
