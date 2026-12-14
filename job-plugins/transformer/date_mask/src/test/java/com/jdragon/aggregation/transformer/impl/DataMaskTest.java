package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import org.junit.Test;

import java.util.Map;

import static org.junit.Assert.assertEquals;

public class DataMaskTest {
    private static final Map<String, Object> MASK = Map.of(
            "blankValuePolicy", "TRANSFORM", "charset", "UTF-8", "shortValuePolicy", "MASK");
    private final DataMask plugin = new DataMask();

    private String mask(String value, String mode, int prefix, int middle, int suffix) {
        return mask(null, value, mode, prefix, middle, suffix);
    }

    private String mask(Map<String, Object> context, String value, String mode, int prefix, int middle, int suffix) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        if (context == null) {
            plugin.evaluate(record, 0, mode, prefix, middle, suffix);
        } else {
            plugin.evaluate(record, context, 0, mode, prefix, middle, suffix);
        }
        return record.getColumn(0).asString();
    }

    @Test public void overlappingRangesPreserveCharacterPositions() {
        assertEquals("ABCDE***", mask("ABCDEFGH", "show", 5, 2, 0));
        assertEquals("***DEFGH", mask("ABCDEFGH", "show", 0, 2, 5));
        assertEquals("AB*DE*GH", mask("ABCDEFGH", "show", 2, 2, 2));
        assertEquals("ABC*****", mask("ABCDEFGH", "hide", 0, 2, 5));
    }

    @Test public void charactersAreCountedByUnicodeCodePoint() {
        assertEquals("🚀**语", mask("🚀星系语", "show", 1, 0, 1));
        assertEquals("*星系*", mask("🚀星系语", "hide", 1, 0, 1));
    }

    @Test public void legacyShortValueAndNullBehavior() {
        assertEquals("ABC", mask("ABC", "show", 2, 0, 1));
        assertEquals("***", mask("ABC", "hide", 5, 0, 0));
        assertEquals("   ", mask("   ", "hide", 1, 0, 0));
        assertEquals("ABC", mask("ABC", "", 1, 0, 0));
        assertEquals("ABC", mask("ABC", "show", 0, 0, 0));
        assertEquals(null, mask(null, "show", 1, 0, 0));
    }

    @Test public void shortValueMaskingIsIndependentOfBlankHandling() {
        Map<String, Object> blanks = Map.of("blankValuePolicy", "TRANSFORM");
        Map<String, Object> shorts = Map.of("shortValuePolicy", "MASK");
        assertEquals("🚀文", mask(blanks, "🚀文", "show", 1, 0, 1));
        assertEquals("******", mask(shorts, "🚀文", "show", 1, 0, 1));
        assertEquals(" ", mask(shorts, " ", "show", 1, 0, 1));
        assertEquals("*  ", mask(blanks, "   ", "hide", 1, 0, 0));
        assertEquals("******", mask(MASK, "🚀文", "show", 1, 1, 1));
        assertEquals("******", mask(MASK, "", "show", 1, 0, 1));
        assertEquals("******", mask(MASK, "  ", "show", 1, 0, 1));
        assertEquals("🚀*文", mask(MASK, "🚀海文", "show", 1, 0, 1));
        assertEquals("**", mask(MASK, "🚀文", "hide", 1, 0, 1));
        assertEquals(null, mask(MASK, null, "show", 1, 0, 1));
        assertEquals("🚀文", mask("🚀文", "show", 1, 0, 1));
    }
}
