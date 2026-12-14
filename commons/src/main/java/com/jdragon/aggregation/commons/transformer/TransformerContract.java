package com.jdragon.aggregation.commons.transformer;

import com.jdragon.aggregation.commons.util.Configuration;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Immutable public contracts read from plugin manifests, also available without a running plugin host. */
public final class TransformerContract {
    private static final List<String> CODES = List.of("aes_str", "rsa_str", "sm2_str", "des_str", "3des_str",
            "idea_str", "SHA256_str", "MD5_str", "date_mask", "string_cut");
    private static final Map<String, Map<String, Object>> DEFINITIONS = load();

    private TransformerContract() {}

    public static List<String> codes() { return CODES; }

    public static Map<String, Object> describe(String code) {
        return DEFINITIONS.getOrDefault(code, Map.of());
    }

    @SuppressWarnings("unchecked")
    public static List<String> parameterNames(String code) {
        return (List<String>) describe(code).getOrDefault("parameterNames", List.of());
    }

    private static Map<String, Map<String, Object>> load() {
        Map<String, Map<String, Object>> result = new LinkedHashMap<>();
        for (String code : CODES) {
            String path = "/META-INF/aggregation/transformers/" + code + "/src/main/resources/transformer.json";
            try (InputStream in = TransformerContract.class.getResourceAsStream(path)) {
                if (in == null) throw new IllegalStateException("Missing transformer contract: " + code);
                result.put(code, parse(code, new String(in.readAllBytes(), StandardCharsets.UTF_8)));
            } catch (IOException ex) {
                throw new UncheckedIOException("Unable to read transformer contract", ex);
            }
        }
        return Map.copyOf(result);
    }

    public static Map<String, Object> parse(String code, String json) {
        Configuration config = Configuration.from(json);
        if (!code.equals(config.getString("name"))) throw new IllegalArgumentException("Unexpected plugin name");
        if (config.getString("contractVersion") == null) return Map.of(); // Legacy plugins use positional binding.
        List<Map<String, Object>> parameters = config.getListConfiguration("parameters").stream().map(item -> {
            @SuppressWarnings("unchecked") Map<String, Object> values = new LinkedHashMap<>((Map<String, Object>) item.getInternal());
            if (values.get("options") instanceof List<?> options) values.put("options", List.copyOf(options));
            return Map.copyOf(values);
        }).toList();
        List<String> names = parameters.stream().map(item -> (String) item.get("name")).toList();
        if (names.stream().anyMatch(n -> n == null || n.isBlank()) || names.stream().distinct().count() != names.size()) {
            throw new IllegalArgumentException("Invalid parameter names in " + code);
        }
        return Map.of("name", code, "contractVersion", config.getString("contractVersion"), "parameters", parameters,
                "parameterNames", names, "capabilities", Map.copyOf(config.getMap("capabilities")));
    }
}
