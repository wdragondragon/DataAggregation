package com.jdragon.aggregation.pluginloader.runtime;

import com.jdragon.aggregation.commons.transformer.TransformerContract;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

/** Compares the runtime plugin descriptor with the contract used by offline clients. */
public final class TransformerDescriptor {
    private TransformerDescriptor() {}

    public static List<String> codes() { return TransformerContract.codes(); }

    public static Map<String, Object> describe(String code) {
        return TransformerContract.describe(code);
    }

    public static List<String> parameterNames(String code) {
        return TransformerContract.parameterNames(code);
    }

    public static Map<String, Object> describe(ResolvedPlugin plugin) {
        try {
            return TransformerContract.parse(plugin.getPluginName(), Files.readString(plugin.getDirectory().resolve("transformer.json")));
        } catch (IOException ex) {
            throw new UncheckedIOException("Cannot read plugin contract", ex);
        }
    }
}
