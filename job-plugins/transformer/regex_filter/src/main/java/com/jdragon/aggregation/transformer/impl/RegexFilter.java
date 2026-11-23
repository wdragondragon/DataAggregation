package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.Column;
import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transformer.TransformerErrorCode;

import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/** Filters whole records using Java regular-expression full matching. */
public final class RegexFilter extends Transformer {

    public RegexFilter() {
        setTransformerName("regex_filter");
    }

    @Override
    public Record evaluate(Record record, Object... paras) {
        if (record == null || paras == null || paras.length != 3 || !(paras[0] instanceof Integer)) {
            throw illegalParameter("expected columnIndex, saveOrDelete and regex");
        }
        int columnIndex = (Integer) paras[0];
        if (columnIndex < 0 || columnIndex >= record.getColumnNumber()) {
            throw illegalParameter("columnIndex is out of bounds");
        }
        String saveOrDelete = stringParameter(paras[1], "saveOrDelete");
        String regex = stringParameter(paras[2], "regex");
        if (!"save".equals(saveOrDelete) && !"delete".equals(saveOrDelete)) {
            throw illegalParameter("saveOrDelete must be save or delete");
        }
        Pattern pattern;
        try {
            pattern = Pattern.compile(regex);
        } catch (PatternSyntaxException failure) {
            throw illegalParameter("regex is not a valid Java regular expression: " + failure.getDescription());
        }

        Column column = record.getColumn(columnIndex);
        if (column != null && column.getType() != Column.Type.STRING
                && column.getType() != Column.Type.INT && column.getType() != Column.Type.LONG
                && column.getType() != Column.Type.DOUBLE) {
            return record;
        }
        try {
            String value = column == null ? null : column.asString();
            boolean matched = value != null && !value.isBlank() && pattern.matcher(value).matches();
            return "save".equals(saveOrDelete) == matched ? record : null;
        } catch (Exception failure) {
            throw AggregationException.asException(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION,
                    "regex_filter failed at column " + columnIndex, failure);
        }
    }

    private static String stringParameter(Object value, String name) {
        if (!(value instanceof String) || ((String) value).isBlank()) {
            throw illegalParameter(name + " must be a non-blank string");
        }
        // Whitespace is meaningful in Java regular expressions and is never trimmed.
        return (String) value;
    }

    private static AggregationException illegalParameter(String message) {
        return AggregationException.asException(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER,
                "regex_filter " + message);
    }
}
