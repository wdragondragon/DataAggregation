package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerExecutionOptions;
import com.jdragon.aggregation.transformer.TransformerErrorCode;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/** Retain or delete the prefix and suffix without splitting surrogate pairs. */
public class StringCut extends Transformer {
    public StringCut() { setTransformerName("string_cut"); }

    @Override
    public Record evaluate(Record record, Object... paras) {
        return evaluate(record, Map.of(), paras);
    }

    @Override
    public Record evaluate(Record record, Map<String, Object> context, Object... paras) {
        TransformerExecutionOptions options = TransformerExecutionOptions.from(context);
        try {
            if (paras == null || paras.length != 4) throw new IllegalArgumentException();
            int index = (Integer) paras[0];
            String mode = paras[1].toString();
            String text = record.getColumn(index).asString();
            if (text == null || (!options.transformBlankValues() && StringUtils.isBlank(text))) return record;
            boolean save = "save".equals(mode);
            if (!save && !"delete".equals(mode)) {
                if (context == null || context.isEmpty()) return record;
                throw new IllegalArgumentException();
            }
            int before = count(paras[2]);
            int after = count(paras[3]);
            String result;
            if (before == 0 && after == 0) {
                if (options.maskShortValues()) throw new IllegalArgumentException();
                return record;
            } else if (text.codePointCount(0, text.length()) <= (long) before + after) {
                if (save && !options.maskShortValues()) return record;
                result = save ? "******" : "";
            } else {
                int start = text.offsetByCodePoints(0, before);
                int end = text.offsetByCodePoints(text.length(), -after);
                result = save ? text.substring(0, start) + text.substring(end) : text.substring(start, end);
            }
            record.setColumn(index, new StringColumn(result));
            return record;
        } catch (RuntimeException ex) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "Invalid cut parameters");
        }
    }

    private static int count(Object value) {
        String text = value.toString();
        return StringUtils.isBlank(text) ? 0 : Math.max(0, Integer.parseInt(text));
    }
}
