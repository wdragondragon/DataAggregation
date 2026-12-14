package com.jdragon.aggregation.core.transformer;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Map;

/** Immutable text options read by plugins from the context of a single call. */
public record TransformerExecutionOptions(boolean transformBlankValues, Charset charset, boolean maskShortValues) {
    private static final TransformerExecutionOptions DEFAULT =
            new TransformerExecutionOptions(false, Charset.defaultCharset(), false);
    private static final TransformerExecutionOptions UTF8_TEXT =
            new TransformerExecutionOptions(true, StandardCharsets.UTF_8, false);
    private static final TransformerExecutionOptions UTF8_MASK =
            new TransformerExecutionOptions(true, StandardCharsets.UTF_8, true);

    public static TransformerExecutionOptions from(Map<String, Object> context) {
        if (context == null || context.isEmpty()) return DEFAULT;
        boolean transform = "TRANSFORM".equals(context.get("blankValuePolicy"));
        boolean mask = "MASK".equals(context.get("shortValuePolicy"));
        Object charset = context.get("charset");
        if (transform && "UTF-8".equals(charset)) return mask ? UTF8_MASK : UTF8_TEXT;
        if (!transform && !mask && charset == null) return DEFAULT;
        return new TransformerExecutionOptions(transform,
                charset == null ? Charset.defaultCharset() : Charset.forName(charset.toString()), mask);
    }
}
