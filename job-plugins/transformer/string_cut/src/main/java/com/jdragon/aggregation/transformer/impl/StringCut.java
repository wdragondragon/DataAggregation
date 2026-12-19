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
            String saveOrDelete = paras[1].toString();
            String text = record.getColumn(index).asString();
            if (text == null || (!options.transformBlankValues() && StringUtils.isBlank(text))) return record;
            boolean save = "save".equals(saveOrDelete);
            if (!save && !"delete".equals(saveOrDelete)) {
                if (context == null || context.isEmpty()) return record;
                throw new IllegalArgumentException();
            }
            int beforeNum = count(paras[2]);
            int afterNum = count(paras[3]);
            String result;
            if (beforeNum == 0 && afterNum == 0) {
                if (options.maskShortValues()) throw new IllegalArgumentException();
                return record;
            } else if (text.codePointCount(0, text.length()) <= (long) beforeNum + afterNum) {
                if (save && !options.maskShortValues()) return record;
                result = save ? "******" : "";
            } else {
                int start = text.offsetByCodePoints(0, beforeNum);
                int end = text.offsetByCodePoints(text.length(), -afterNum);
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
