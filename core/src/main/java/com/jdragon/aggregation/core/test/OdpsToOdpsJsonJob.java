package com.jdragon.aggregation.core.test;

import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.job.JobContainer;
import com.jdragon.aggregation.datasource.AbstractDataSourcePlugin;
import com.jdragon.aggregation.datasource.BaseDataSourceDTO;
import com.jdragon.aggregation.datasource.SourcePluginType;
import com.jdragon.aggregation.pluginloader.PluginClassLoaderCloseable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.util.LinkedHashMap;
import java.util.Map;

public class OdpsToOdpsJsonJob {

    private static final Logger LOG = LoggerFactory.getLogger(OdpsToOdpsJsonJob.class);

    private static final String DEFAULT_CONFIG_PATH =
            "C:\\dev\\ideaProject\\cloud-parent-springboot3\\DataAggregation\\core\\src\\main\\resources\\odpsToOdps.json";

    private static final String[] PREPARE_SQL = {
            "create table if not exists codex_odps_writer_20260605123600 " +
                    "(id bigint, customer_name string, amount decimal(18,2), biz_date string);",
            "create table if not exists codex_odps_writer_pt_20260605123600 " +
                    "(id bigint, customer_name string, amount decimal(18,2), biz_date string) " +
                    "partitioned by (dt string);",
            "create table if not exists codex_odps_writer_dyn_20260605123600 " +
                    "(id bigint, customer_name string, amount decimal(18,2)) " +
                    "partitioned by (dt string);"
    };

    public static void main(String[] args) {
        String configPath = resolveConfigPath(args);
        File configFile = new File(configPath);
        if (!configFile.exists()) {
            throw new IllegalArgumentException("odpsToOdps config file not found: " + configFile.getAbsolutePath());
        }

        Configuration configuration = Configuration.from(configFile);
        if (Boolean.parseBoolean(System.getProperty("odps.to.odps.prepare", "false"))) {
            prepareTargetTables(configuration);
        }

        LOG.info("start odps to odps job with config: {}", configFile.getAbsolutePath());
        JobContainer container = new JobContainer(configuration);
        container.start();
    }

    private static void prepareTargetTables(Configuration configuration) {
        BaseDataSourceDTO dataSource = buildDataSource(configuration.getConfiguration("writer.config.connect"));
        try (PluginClassLoaderCloseable loaderSwapper =
                     PluginClassLoaderCloseable.newCurrentThreadClassLoaderSwapper(SourcePluginType.SOURCE, "odps")) {
            AbstractDataSourcePlugin sourcePlugin = loaderSwapper.loadPlugin();
            for (String sql : PREPARE_SQL) {
                LOG.info("prepare odps target table with sql: {}", sql);
                sourcePlugin.executeUpdate(dataSource, sql);
            }
        } catch (Exception e) {
            throw new RuntimeException("prepare odps target tables failed: " + e.getMessage(), e);
        }
    }

    private static BaseDataSourceDTO buildDataSource(Configuration connect) {
        if (connect == null) {
            throw new IllegalArgumentException("Missing writer.config.connect");
        }
        BaseDataSourceDTO dataSource = new BaseDataSourceDTO();
        dataSource.setType(defaultIfBlank(connect.getString("type"), "odps"));
        dataSource.setHost(connect.getString("host"));
        dataSource.setDatabase(connect.getString("database"));
        dataSource.setUserName(connect.getString("userName"));
        dataSource.setPassword(connect.getString("password"));
        Map<String, String> extraParams = connect.getMap("extraParams", new LinkedHashMap<>(), String.class);
        dataSource.setExtraParams(extraParams == null ? new LinkedHashMap<>() : extraParams);
        return dataSource;
    }

    private static String resolveConfigPath(String[] args) {
        if (args != null && args.length > 0 && hasText(args[0])) {
            return args[0].trim();
        }
        String configured = System.getProperty("odps.to.odps.config");
        if (hasText(configured)) {
            return configured.trim();
        }
        return DEFAULT_CONFIG_PATH;
    }

    private static String defaultIfBlank(String value, String defaultValue) {
        return hasText(value) ? value : defaultValue;
    }

    private static boolean hasText(String value) {
        return value != null && value.trim().length() > 0;
    }
}
