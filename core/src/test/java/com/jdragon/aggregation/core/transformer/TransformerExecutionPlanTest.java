package com.jdragon.aggregation.core.transformer;

import com.jdragon.aggregation.commons.element.Record;
import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.core.plugin.Transformer;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import com.jdragon.aggregation.pluginloader.runtime.TransformerDescriptor;
import org.junit.Test;

import com.jdragon.aggregation.commons.util.Configuration;
import com.jdragon.aggregation.core.enums.State;
import com.jdragon.aggregation.core.statistics.communication.Communication;
import com.jdragon.aggregation.core.transport.exchanger.TransformerExchanger;
import com.jdragon.aggregation.core.utils.TransformerUtil;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.function.UnaryOperator;

import static org.junit.Assert.*;

public class TransformerExecutionPlanTest {
    private TransformerExecution step(UnaryOperator<Record> body) {
        TransformerInfo info = new TransformerInfo();
        info.setClassLoader(new ClassLoader() {});
        info.setTransformer(new Transformer() {
            @Override public Record evaluate(Record record, Object... paras) {
                assertSame(info.getClassLoader(), Thread.currentThread().getContextClassLoader());

                return body.apply(record);
            }
        });
        info.getTransformer().setTransformerName("transformation");
        TransformerExecutionParas binding = new TransformerExecutionParas();
        binding.setColumnIndex(0);
        binding.setTContext(Map.of("blankValuePolicy", "TRANSFORM", "charset", "UTF-8"));
        TransformerExecution execution = new TransformerExecution(info, binding);
        execution.genFinalParas();
        return execution;
    }

    private Record row() {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn("first"));
        return record;
    }

    @Test public void managedChainCopiesOnceAndUsesOneOrderedInvocationPerStep() {
        ClassLoader before = Thread.currentThread().getContextClassLoader();
        AtomicInteger copies = new AtomicInteger();
        DefaultRecord original = new DefaultRecord() {
            @Override public DefaultRecord clone() throws CloneNotSupportedException {
                copies.incrementAndGet();
                return super.clone();
            }
        };
        original.addColumn(new StringColumn("first"));
        List<Record> refs = new ArrayList<>();
        List<Integer> hooks = new ArrayList<>();
        List<TransformerExecution> steps = List.of(
                step(r -> { refs.add(r); r.setColumn(0, new StringColumn("second")); return r; }),
                step(r -> { refs.add(r); assertEquals("second", r.getColumn(0).asString()); return r; }));
        TransformerExchanger exchanger = new TransformerExchanger(steps, new Communication(), null) {};
        exchanger.setTransformerRuntime(new TransformerRuntime() {
            @Override public boolean suppressDirtyRecords() { return true; }
            @Override public void beforeStep(int ordinal, Record row) { hooks.add(ordinal); refs.add(row); }
            @Override public void afterStep(int ordinal, Record row) { hooks.add(ordinal); refs.add(row); }
        });
        Record result = exchanger.doTransformer(original);
        assertEquals(1, copies.get());
        assertEquals(List.of(0, 0, 1, 1), hooks);
        assertTrue(refs.stream().allMatch(r -> r == result));
        assertEquals("second", result.getColumn(0).asString());
        assertEquals("first", original.getColumn(0).asString());
        assertSame(before, Thread.currentThread().getContextClassLoader());
    }

    @Test public void filteringPassesNullToCallbackAndSkipsFollowingSteps() {
        AtomicInteger seen = new AtomicInteger();
        var exchanger = new TransformerExchanger(List.of(step(r -> null), step(r -> {
            fail("Unexpected step"); return r;
        })), new Communication(), null) {};
        exchanger.setTransformerRuntime(new TransformerRuntime() {
            @Override public void afterStep(int ordinal, Record row) {
                assertNull(row);
                seen.incrementAndGet();
            }
        });
        assertNull(exchanger.doTransformer(row()));
        assertEquals(1, seen.get());
    }

    @Test public void runtimeMayRejectFilteredOrMalformedRowsWithoutDisclosingValues() {
        ClassLoader before = Thread.currentThread().getContextClassLoader();
        for (TransformerExecution step : List.of(step(r -> null), step(r -> new DefaultRecord()),
                step(r -> { throw new IllegalArgumentException("test-only value"); }))) {
            Communication communication = new Communication();
            TransformerExchanger exchanger = new TransformerExchanger(List.of(step), communication, null) {};
            exchanger.setTransformerRuntime(new TransformerRuntime() {
                @Override public boolean suppressDirtyRecords() { return true; }
                @Override public void afterStep(int ordinal, Record row) {
                    if (row == null || row.getColumnNumber() != 1) throw new IllegalStateException("test-only data");
                }
            });
            try {
                exchanger.doTransformer(row());
                fail();
            } catch (IllegalStateException expected) {
                assertNull(expected.getCause());
                assertFalse(expected.getMessage().contains("test-only"));
                assertSame(expected, communication.getThrowable());
                assertEquals(State.FAILED, communication.getState());
            }
            assertSame(before, Thread.currentThread().getContextClassLoader());
        }
    }

    @Test public void namedParametersBindInDescriptorOrder() {
        assertEquals(10, TransformerDescriptor.codes().size());
        assertEquals(List.of("show", "3", "0", "4"), TransformerParameterBinder.bind("date_mask",
                Map.of("afterNum", 4, "hideOrShow", "show", "beforeNum", 3)));
        assertEquals(List.of(""), TransformerParameterBinder.bind("SHA256_str", Map.of()));
        assertEquals(List.of("key", "option"), TransformerDescriptor.parameterNames("sm2_str"));
    }

    @Test public void runtimeVerifiesEmptyChainAndHidesInitializationFailures() {
        List<String> events = new ArrayList<>();
        TransformerRuntime runtime = new TransformerRuntime() {
            @Override public void initialize() { events.add("init"); }
            @Override public void verify(int count) { events.add("verify " + count); }
        };
        TransformerUtil.buildTransformerInfo(Configuration.newDefault(), List.of(), runtime);
        assertEquals(List.of("init", "verify 0"), events);
        Configuration config = Configuration.from("""
                {"transformer":[{"name":"dx_substr","failurePolicy":"FAIL_FAST",
                "parameter":{"columnIndex":0,"paras":["1","2"]}}]}
                """);
        assertEquals(TransformerFailurePolicy.FAIL_FAST,
                TransformerUtil.buildTransformerInfo(config, List.of()).get(0).getFailurePolicy());
        try {
            TransformerUtil.buildTransformerInfo(config, List.of(), new TransformerRuntime() {
                @Override public void bind(int ordinal, TransformerExecution step) {
                    throw new IllegalStateException("synthetic confidential parameter");
                }
            });
            fail();
        } catch (IllegalStateException rejected) {
            assertNull(rejected.getCause());
            assertFalse(rejected.toString().contains("confidential"));
        }
    }
}
