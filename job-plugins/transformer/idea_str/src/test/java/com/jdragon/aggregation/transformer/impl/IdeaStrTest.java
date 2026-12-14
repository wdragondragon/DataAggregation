package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import org.junit.Test;

import java.security.SecureRandom;
import java.util.Base64;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

public class IdeaStrTest {
    @Test public void standaloneProviderSupportsUtf8RoundTrips() {
        IdeaStr plugin = new IdeaStr();
        Map<String, Object> context = Map.of("blankValuePolicy", "TRANSFORM", "charset", "UTF-8");
        byte[] bytes = new byte[16];
        new SecureRandom().nextBytes(bytes);
        String key = Base64.getEncoder().encodeToString(bytes);
        for (String input : new String[]{"", "  ", "客户🚀", "长文本".repeat(150)}) {
            DefaultRecord record = new DefaultRecord();
            record.addColumn(new StringColumn(input));
            plugin.evaluate(record, context, 0, key, "encrypt");
            assertNotEquals(input, record.getColumn(0).asString());
            plugin.evaluate(record, context, 0, key, "decrypt");
            assertEquals(input, record.getColumn(0).asString());
        }
    }
}
