package com.jdragon.aggregation.core.transformer;

import com.jdragon.aggregation.pluginloader.runtime.TransformerDescriptor;
import java.util.List;
import java.util.Map;

/** Canonical binding, independent of the iteration order of the source object. */
public final class TransformerParameterBinder {
    private TransformerParameterBinder() {}

    @SuppressWarnings("unchecked")
    public static List<String> bind(String code, Map<String, ?> values) {
        Map<String, Object> descriptor = TransformerDescriptor.describe(code);
        List<Map<String, Object>> fields = (List<Map<String, Object>>) descriptor.get("parameters");
        if (fields == null || !TransformerDescriptor.parameterNames(code).containsAll(values.keySet())) {
            throw new IllegalArgumentException("Unknown transformer or parameter");
        }
        return fields.stream().map(field -> {
            String name = (String) field.get("name");
            Object value = values.get(name);
            if (value == null) value = field.get("defaultValue");
            if (value == null && Boolean.TRUE.equals(field.get("required"))) {
                throw new IllegalArgumentException("Missing transformer parameter: " + name);
            }
            String text = value == null ? "" : value.toString();
            if (field.get("options") instanceof List<?> options && !options.contains(text)) {
                throw new IllegalArgumentException("Invalid transformer option: " + name);
            }
            if ("INTEGER".equals(field.get("type"))) {
                try {
                    int number = Integer.parseInt(text);
                    if (field.get("min") instanceof Number min && number < min.intValue()) throw new NumberFormatException();
                } catch (NumberFormatException invalid) {
                    throw new IllegalArgumentException("Invalid transformer count: " + name);
                }
            }
            return text;
        }).toList();
    }
}
