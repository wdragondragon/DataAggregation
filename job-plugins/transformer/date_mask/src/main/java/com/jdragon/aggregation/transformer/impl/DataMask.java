package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerExecutionOptions;
import com.jdragon.aggregation.transformer.TransformerErrorCode;
import org.apache.commons.lang3.StringUtils;

import java.util.Map;

/** Mask the union of three ranges without ever moving or splitting a code point. */
public class DataMask extends Transformer {
    public DataMask() {
        setTransformerName("date_mask");
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        return evaluate(record, Map.of(), paras);
    }

    @Override
    public Record evaluate(Record record, Map<String, Object> context, Object... paras) {
        TransformerExecutionOptions options = TransformerExecutionOptions.from(context);
        try {
            if (paras == null || paras.length != 5) throw new IllegalArgumentException();
            int index = (Integer) paras[0];
            String hideOrShow = paras[1].toString();
            String input = record.getColumn(index).asString();
            if (input == null || (!options.transformBlankValues() && StringUtils.isBlank(input))) return record;
            boolean show = "show".equals(hideOrShow);
            if (!show && !"hide".equals(hideOrShow)) {
                if (context == null || context.isEmpty()) return record;
                throw new IllegalArgumentException();
            }
            int beforeNum = count(paras[2]);
            int centerNum = count(paras[3]);
            int afterNum = count(paras[4]);
            int size = input.codePointCount(0, input.length());
            long total = (long) beforeNum + centerNum + afterNum;
            if (total == 0) {
                if (options.maskShortValues()) throw new IllegalArgumentException();
                return record;
            }
            if (show && size <= total) {
                if (options.maskShortValues()) record.setColumn(index, new StringColumn("******"));
                return record;
            }
            int start = Math.max(0, size / 2 - centerNum / 2);
            StringBuilder result = new StringBuilder(input.length());
            for (int i = 0, offset = 0; i < size; i++) {
                int ch = input.codePointAt(offset);
                boolean selected = i < beforeNum || i >= size - afterNum || (i >= start && i - start < centerNum);
                result.appendCodePoint(selected == show ? ch : '*');
                offset += Character.charCount(ch);
            }
            record.setColumn(index, new StringColumn(result.toString()));
            return record;
        } catch (RuntimeException ex) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                    "Invalid masking parameters");
        }
    }

    private static int count(Object value) {
        String text = value.toString();
        return StringUtils.isBlank(text) ? 0 : Math.max(0, Integer.parseInt(text));
    }
}
