package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class StringCutTest {
    private static final Map<String, Object> MASK = Map.of(
            "blankValuePolicy", "TRANSFORM", "charset", "UTF-8", "shortValuePolicy", "MASK");
    private final StringCut plugin = new StringCut();

    private String cut(Map<String, Object> context, String value, String mode, int before, int after) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        if (context == null) {
            plugin.evaluate(record, 0, mode, before, after);
        } else {
            plugin.evaluate(record, context, 0, mode, before, after);
        }
        return record.getColumn(0).asString();
    }

    @Test public void ordinaryJobsKeepShortSavedValuesAndSkipBlanks() {
        assertEquals("🚀文", cut(null, "🚀文", "save", 1, 1));
        assertEquals("🚀文", cut(Map.of(), "🚀文", "save", 1, 2));
        assertEquals("", cut(null, "🚀文", "delete", 2, 1));
        assertEquals("   ", cut(null, "   ", "delete", 1, 1));
        assertEquals("ABC", cut(null, "ABC", "", 1, 1));
        assertEquals("ABC", cut(null, "ABC", "save", 0, 0));
    }

    @Test public void shortValuePolicyAppliesToSaveOnly() {
        assertEquals("******", cut(MASK, "🚀文", "save", 1, 1));
        assertEquals("******", cut(MASK, "🚀", "save", 2, 1));
        assertEquals("******", cut(MASK, "🌏", "save", Integer.MAX_VALUE, 1));
        assertEquals("", cut(MASK, "🚀文", "delete", 1, 1));
        assertEquals("🚀🌏", cut(MASK, "🚀你好🌏", "save", 1, 1));
        assertEquals("你好", cut(MASK, "🚀你好🌏", "delete", 1, 1));
        assertEquals("🚀文", cut(Map.of("blankValuePolicy", "TRANSFORM"), "🚀文", "save", 1, 1));
    }

    @Test public void blankValuesAndNullHaveDistinctSemantics() {
        assertEquals("******", cut(MASK, "", "save", 1, 1));
        assertEquals("******", cut(MASK, "  ", "save", 1, 1));
        assertEquals(" ", cut(MASK, "   ", "delete", 1, 1));
        assertEquals("  ", cut(Map.of("shortValuePolicy", "MASK"), "  ", "save", 1, 1));
        assertNull(cut(MASK, null, "save", 1, 1));
    }
}
