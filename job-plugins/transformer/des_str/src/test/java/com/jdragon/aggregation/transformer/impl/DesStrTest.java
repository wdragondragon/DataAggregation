package com.jdragon.aggregation.transformer.impl;

import com.jdragon.aggregation.commons.element.StringColumn;
import com.jdragon.aggregation.core.transport.record.DefaultRecord;
import org.junit.Before;
import org.junit.Test;

import javax.crypto.KeyGenerator;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;

public class DesStrTest {
    private static final Map<String, Object> UTF8 = Map.of("blankValuePolicy", "TRANSFORM", "charset", "UTF-8");
    private final DesStr plugin = new DesStr();
    private String key;

    @Before public void createTestKey() throws Exception {
        key = Base64.getEncoder().encodeToString(KeyGenerator.getInstance("DES").generateKey().getEncoded());
    }

    private String apply(Map<String, Object> context, String value, String operation) {
        DefaultRecord record = new DefaultRecord();
        record.addColumn(new StringColumn(value));
        if (context == null) {
            plugin.evaluate(record, 0, key, operation);
        } else {
            plugin.evaluate(record, context, 0, key, operation);
        }
        return record.getColumn(0).asString();
    }

    private String expectedCiphertext(String value, Charset charset) throws Exception {
        byte[] bytes = new DESEncryption().encrypt(Base64.getDecoder().decode(key), value.getBytes(charset));
        return Base64.getEncoder().encodeToString(bytes);
    }

    @Test public void explicitEncodingDoesNotChangeLegacyCalls() throws Exception {
        String input = "中文🚀";
        String encoded = apply(UTF8, input, "encrypt");
        assertEquals(expectedCiphertext(input, StandardCharsets.UTF_8), encoded);
        assertEquals(input, apply(UTF8, encoded, "decrypt"));
        assertEquals(expectedCiphertext(input, Charset.defaultCharset()), apply(null, input, "encrypt"));
        assertEquals(DesStr.encrypt(input, key), apply(Map.of(), input, "encrypt"));
        assertEquals(DesStr.decrypt(encoded, key), apply(null, encoded, "decrypt"));
        Map<String, Object> utf16 = Map.of("charset", "UTF-16LE");
        assertEquals(expectedCiphertext(input, StandardCharsets.UTF_16LE), apply(utf16, input, "encrypt"));
        assertEquals(input, apply(utf16, apply(utf16, input, "encrypt"), "decrypt"));
    }

    @Test public void blankHandlingIsExplicitAndNullAlwaysPassesThrough() throws Exception {
        for (String value : new String[]{"", " ", "\t\n"}) {
            assertEquals(value, apply(null, value, "encrypt"));
            assertEquals(value, apply(Map.of("charset", "UTF-8"), value, "encrypt"));
            String encoded = apply(UTF8, value, "encrypt");
            assertEquals(expectedCiphertext(value, StandardCharsets.UTF_8), encoded);
            assertEquals(value, apply(UTF8, encoded, "decrypt"));
        }
        assertNull(apply(UTF8, null, "encrypt"));
    }

    @Test public void sharedPluginDoesNotMixConcurrentContexts() throws Exception {
        ExecutorService threads = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);
        try {
            String encoded = expectedCiphertext("  ", StandardCharsets.UTF_8);
            Future<Void> transform = threads.submit(() -> {
                start.await();
                for (int i = 0; i < 200; i++) {
                    assertEquals(encoded, apply(UTF8, "  ", "encrypt"));
                    assertEquals("  ", apply(null, "  ", "encrypt"));
                }
                return null;
            });
            Future<Void> skip = threads.submit(() -> {
                start.await();
                for (int i = 0; i < 200; i++) {
                    assertEquals("  ", apply(Map.of(), "  ", "encrypt"));
                    assertEquals(encoded, apply(UTF8, "  ", "encrypt"));
                }
                return null;
            });
            start.countDown();
            transform.get(15, TimeUnit.SECONDS);
            skip.get(15, TimeUnit.SECONDS);
        } finally {
            threads.shutdownNow();
        }
    }
}
