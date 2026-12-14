package com.jdragon.aggregation.core.transformer;

import com.jdragon.aggregation.commons.element.Record;

/** One invocation boundary for batch, streaming and online callers. The caller applies failure policy. */
public final class TransformerInvoker {
    private TransformerInvoker() {}

    public static Record invoke(TransformerExecution execution, Record record) {
        Thread thread = Thread.currentThread();
        ClassLoader original = thread.getContextClassLoader();
        ClassLoader plugin = execution.getClassLoader();
        try {
            if (plugin != null && plugin != original) thread.setContextClassLoader(plugin);
            return execution.getTransformer().evaluate(record, execution.getTContext(), execution.getFinalParas());
        } finally {
            if (thread.getContextClassLoader() != original) thread.setContextClassLoader(original);
        }
    }
}
