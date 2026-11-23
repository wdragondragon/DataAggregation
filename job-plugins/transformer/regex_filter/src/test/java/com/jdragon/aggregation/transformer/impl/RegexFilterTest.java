package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.BoolColumn;
import com.jdragon.aggregation.commons.element.BytesColumn;
import com.jdragon.aggregation.commons.element.Column;
import com.jdragon.aggregation.commons.element.DateColumn;
import com.jdragon.aggregation.commons.element.DoubleColumn;
import com.jdragon.aggregation.commons.element.LongColumn;
import com.jdragon.aggregation.commons.element.ObjectColumn;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.commons.exception.AggregationException;
import com.jdragon.aggregation.core.transformer.TransformerErrorCode;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.junit.Assert.*;

public class RegexFilterTest {

    private final RegexFilter transformer = new RegexFilter();

    @Test
    public void savesMatchesAndDeletesNonMatchesOrTheInverse() {
        assertEquals("regex_filter", transformer.getTransformerName());
        DefaultRecord match = row(new StringColumn("AB123"));
        DefaultRecord mismatch = row(new StringColumn("123AB"));
        assertSame(match, transformer.evaluate(match, 1, "save", "[A-Z]{2}[0-9]+"));
        assertNull(transformer.evaluate(mismatch, 1, "save", "[A-Z]{2}[0-9]+"));
        assertNull(transformer.evaluate(match, 1, "delete", "[A-Z]{2}[0-9]+"));
        assertSame(mismatch, transformer.evaluate(mismatch, 1, "delete", "[A-Z]{2}[0-9]+"));
    }

    @Test
    public void matchesTheWholeValueWithoutTrimmingAndSupportsJavaFlags() {
        assertFalse(kept("123abc456", "abc"));
        assertTrue(kept("123abc456", ".*abc.*"));
        assertFalse(kept(" abc ", "abc"));
        assertTrue(kept(" abc ", " abc "));
        assertFalse(kept("ABC", "abc"));
        assertTrue(kept("ABC", "(?i)abc"));
        assertFalse(kept("a\nb", "a.b"));
        assertTrue(kept("a\nb", "(?s)a.b"));
        assertTrue(kept("中文😀", "\\p{IsHan}+\\x{1F600}"));
        assertTrue(kept("ab,cd", "ab,cd"));
        assertTrue(kept("ab12", "(?<letters>[a-z]+)\\d{2}"));
    }

    @Test
    public void nullEmptyAndWhitespaceAreUnmatchedEvenWhenRegexWouldMatch() {
        for (String value : new String[]{null, "", " ", "\t\r\n", "\u2003"}) {
            DefaultRecord record = row(new StringColumn(value));
            assertNull(transformer.evaluate(record, 1, "save", "(?s).*"));
            assertSame(record, transformer.evaluate(record, 1, "delete", "(?s).*"));
        }
        DefaultRecord absentColumn = row(null);
        assertNull(transformer.evaluate(absentColumn, 1, "save", ".*"));
        assertSame(absentColumn, transformer.evaluate(absentColumn, 1, "delete", ".*"));
        DefaultRecord nullNumber = row(new LongColumn());
        assertNull(transformer.evaluate(nullNumber, 1, "save", ".*"));
    }

    @Test
    public void numericColumnsUseTheirStringRepresentationAndStayUnchanged() {
        for (Column column : new Column[]{new LongColumn(123L), new DoubleColumn("123.50"), new IntegerColumn("123")}) {
            DefaultRecord record = row(column);
            Column first = record.getColumn(0);
            Column last = record.getColumn(2);
            assertSame(record, transformer.evaluate(record, 1, "save", "\\d+(\\.\\d+)?"));
            assertSame(column, record.getColumn(1));
            assertSame(first, record.getColumn(0));
            assertSame(last, record.getColumn(2));
            assertEquals(3, record.getColumnNumber());
        }
    }

    @Test
    public void unsupportedColumnsArePreservedInBothModes() {
        for (Column column : new Column[]{new BoolColumn(true), new BytesColumn(new byte[]{1}),
                new DateColumn(new Date()), new ObjectColumn(Map.of("name", "value")), new BytesColumn()}) {
            DefaultRecord record = row(column);
            assertSame(record, transformer.evaluate(record, 1, "save", "never-matches"));
            assertSame(record, transformer.evaluate(record, 1, "delete", ".*"));
            assertSame(column, record.getColumn(1));
        }
    }

    @Test
    public void rejectsInvalidCountTypesIndexesAndOperations() {
        Object[][] arguments = {null, {}, {1}, {1, "save"}, {1, "save", ".*", "extra"},
                {"1", "save", ".*"}, {null, "save", ".*"}, {-1, "save", ".*"}, {3, "save", ".*"},
                {1, null, ".*"}, {1, "", ".*"}, {1, " ", ".*"}, {1, "SAVE", ".*"},
                {1, "keep", ".*"}, {1, " save ", ".*"}, {1, true, ".*"}, {1, "save", 5},
                {1, "save", null}, {1, "save", ""}, {1, "save", " "}};
        for (Object[] paras : arguments) {
            assertIllegal(row(new StringColumn("abc")), paras);
        }
        assertIllegal(null, 1, "save", ".*");
    }

    @Test
    public void validatesRegexEvenOnEmptyOrUnsupportedFields() {
        for (String regex : List.of("[", "(?", "a{2,1}", "\\")) {
            assertIllegal(row(new StringColumn("abc")), 1, "save", regex);
            assertIllegal(row(new StringColumn()), 1, "delete", regex);
            assertIllegal(row(new BoolColumn(true)), 1, "delete", regex);
        }
    }

    @Test
    public void reusedInstanceDoesNotKeepPreviousParameters() {
        for (int index = 0; index < 100; index++) {
            assertTrue(kept("ABC", "[A-Z]+"));
            assertFalse(kept("ABC", "[a-z]+"));
            assertNull(transformer.evaluate(row(new StringColumn("ABC")), 1, "delete", "[A-Z]+"));
        }
    }

    @Test
    public void sharedInstanceHasNoCrossThreadMatcherState() throws Exception {
        ExecutorService executor = Executors.newFixedThreadPool(8);
        try {
            List<Callable<Boolean>> calls = new ArrayList<>();
            for (int index = 0; index < 128; index++) {
                final String value = "ID" + index;
                calls.add(() -> kept(value, value) && !kept(value, "mismatch"));
            }
            for (Future<Boolean> result : executor.invokeAll(calls)) {
                assertTrue(result.get());
            }
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    public void fieldReadFailuresUseTheRuntimeErrorCode() {
        Column broken = new StringColumn("abc") {
            @Override
            public String asString() {
                throw new IllegalStateException("cannot read test column");
            }
        };
        try {
            transformer.evaluate(row(broken), 1, "save", ".*");
            fail("expected runtime failure");
        } catch (AggregationException failure) {
            assertSame(TransformerErrorCode.TRANSFORMER_RUN_EXCEPTION, failure.getErrorCode());
        }
    }

    private boolean kept(String value, String regex) {
        return transformer.evaluate(row(new StringColumn(value)), 1, "save", regex) != null;
    }

    private void assertIllegal(DefaultRecord record, Object... paras) {
        try {
            transformer.evaluate(record, paras);
            fail("expected invalid parameters");
        } catch (AggregationException failure) {
            assertSame(TransformerErrorCode.TRANSFORMER_ILLEGAL_PARAMETER, failure.getErrorCode());
            assertTrue(failure.getMessage().contains("regex_filter"));
        }
    }

    private static DefaultRecord row(Column column) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("before"));
        record.addColumn(column);
        record.addColumn(new StringColumn("after"));
        return record;
    }

    private static final class IntegerColumn extends LongColumn {
        private IntegerColumn(String value) {
            super(value);
            setType(Column.Type.INT);
        }
    }
}
