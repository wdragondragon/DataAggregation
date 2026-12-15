package com.jdragon.aggregation.core.test;

import com.jdragon.aggregation.datasource.AbstractDataSourcePlugin;
import com.jdragon.aggregation.datasource.BaseDataSourceDTO;
import com.jdragon.aggregation.datasource.SourcePluginType;
import com.jdragon.aggregation.pluginloader.PluginClassLoaderCloseable;
import lombok.extern.slf4j.Slf4j;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

@Slf4j
public class OdpsTableListTest {

    private static final String DEFAULT_CONFIG_PATH = "C:\\Users\\jdrag\\Desktop\\odpscmd\\conf\\odps_config.ini";

    public static void main(String[] args) {
        String configPath = getConfigPath(args);
        String keyword = getKeyword(args);
        BaseDataSourceDTO sourceDTO = buildDataSourceDTO(configPath);

        try (PluginClassLoaderCloseable loaderSwapper =
                     PluginClassLoaderCloseable.newCurrentThreadClassLoaderSwapper(SourcePluginType.SOURCE, "odps")) {
            AbstractDataSourcePlugin sourcePlugin = loaderSwapper.loadPlugin();
            List<String> tables = sourcePlugin.getTableNames(sourceDTO, keyword);
            log.info("ODPS project [{}] table count: {}", sourceDTO.getDatabase(), tables.size());
            for (String table : tables) {
                log.info("table: {}", table);
            }
        }
    }

    private static String getConfigPath(String[] args) {
        if (args != null && args.length > 0 && hasText(args[0])) {
            return args[0].trim();
        }
        String systemConfigPath = System.getProperty("odps.config");
        if (hasText(systemConfigPath)) {
            return systemConfigPath.trim();
        }
        return DEFAULT_CONFIG_PATH;
    }

    private static String getKeyword(String[] args) {
        if (args != null && args.length > 1 && hasText(args[1])) {
            return args[1].trim();
        }
        String keyword = System.getProperty("odps.table.keyword");
        return hasText(keyword) ? keyword.trim() : "";
    }

    private static BaseDataSourceDTO buildDataSourceDTO(String configPath) {
        Map<String, String> config = readIniConfig(Paths.get(configPath));
        BaseDataSourceDTO sourceDTO = new BaseDataSourceDTO();
        sourceDTO.setType("odps");
        sourceDTO.setHost(required(config, "end_point"));
        sourceDTO.setDatabase(required(config, "project_name"));
        sourceDTO.setUserName(required(config, "access_id"));
        sourceDTO.setPassword(required(config, "access_key"));

        Map<String, String> extraParams = new LinkedHashMap<>();
        putIfPresent(extraParams, "tunnelEndpoint", config.get("tunnel_endpoint"));
        putIfPresent(extraParams, "projectEnv", config.get("project_env"));
        putIfPresent(extraParams, "regionId", config.get("region_id"));
        putIfPresent(extraParams, "dataworksEndpoint", config.get("dataworks_endpoint"));
        for (Map.Entry<String, String> entry : config.entrySet()) {
            String key = entry.getKey();
            if (key.startsWith("set.") && hasText(entry.getValue())) {
                extraParams.put(key.substring("set.".length()), entry.getValue());
            }
        }
        sourceDTO.setExtraParams(extraParams);
        return sourceDTO;
    }

    private static Map<String, String> readIniConfig(Path configPath) {
        if (!Files.exists(configPath)) {
            throw new IllegalArgumentException("ODPS config file not found: " + configPath);
        }
        Map<String, String> config = new LinkedHashMap<>();
        try (BufferedReader reader = Files.newBufferedReader(configPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = reader.readLine()) != null) {
                String trimmed = line.trim();
                if (trimmed.length() == 0 || trimmed.startsWith("#") || trimmed.startsWith(";")) {
                    continue;
                }
                int splitIndex = trimmed.indexOf('=');
                if (splitIndex <= 0) {
                    continue;
                }
                String key = trimmed.substring(0, splitIndex).trim();
                String value = trimQuotes(trimmed.substring(splitIndex + 1).trim());
                if (key.length() > 0) {
                    config.put(key, value);
                }
            }
        } catch (IOException e) {
            throw new RuntimeException("Read ODPS config file failed: " + configPath, e);
        }
        return config;
    }

    private static String required(Map<String, String> config, String key) {
        String value = config.get(key);
        if (!hasText(value)) {
            throw new IllegalArgumentException("Missing required ODPS config item: " + key);
        }
        return value;
    }

    private static void putIfPresent(Map<String, String> target, String key, String value) {
        if (hasText(value)) {
            target.put(key, value);
        }
    }

    private static String trimQuotes(String value) {
        if (value.length() >= 2) {
            char first = value.charAt(0);
            char last = value.charAt(value.length() - 1);
            if ((first == '"' && last == '"') || (first == '\'' && last == '\'')) {
                return value.substring(1, value.length() - 1);
            }
        }
        return value;
    }

    private static boolean hasText(String value) {
        return value != null && value.trim().length() > 0;
    }
}
