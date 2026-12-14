package com.jdragon.aggregation.pluginloader.runtime;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import static org.junit.Assert.*;

public class TransformerDescriptorTest {
    @Rule public TemporaryFolder temp = new TemporaryFolder();

    @Test public void sameManifestBindsAtBuildTimeAndRuntime() throws Exception {
        Path directory = temp.newFolder().toPath();
        for (String code : TransformerDescriptor.codes()) {
            ResolvedPlugin resolved = new ResolvedPlugin(() -> "transformer", code, directory, "test");
            try (InputStream descriptor = TransformerDescriptor.class.getResourceAsStream(
                    "/META-INF/aggregation/transformers/" + code + "/src/main/resources/transformer.json")) {
                assertNotNull(descriptor);
                Files.write(directory.resolve("transformer.json"), descriptor.readAllBytes());
            }
            assertEquals(TransformerDescriptor.describe(code), TransformerDescriptor.describe(resolved));
        }
        assertEquals(List.of("hideOrShow", "beforeNum", "centerNum", "afterNum"),
                TransformerDescriptor.parameterNames("date_mask"));
        assertTrue(TransformerDescriptor.describe("unregistered").isEmpty());
    }

    @Test public void revisionIsPinnedForOneResolutionOnly() throws Exception {
        Path directory = temp.newFolder().toPath();
        Files.writeString(directory.resolve("transformer.json"), "{}");
        ResolvedPlugin first = new ResolvedPlugin(() -> "transformer", "test", directory, "old");
        String before = first.getContentRevision();
        assertTrue(before.matches("sha256-v2:[0-9a-f]{64}"));
        Files.writeString(directory.resolve("extra.jar"), "changed");
        assertEquals(before, first.getContentRevision());
        ResolvedPlugin next = new ResolvedPlugin(() -> "transformer", "test", directory, "new");
        assertNotEquals(before, next.getContentRevision());
    }

    @Test public void portableOrderAndLegacyPinsRequireIdenticalContent() throws Exception {
        Path directory = temp.newFolder().toPath();
        Files.createDirectory(directory.resolve("libs"));
        Files.writeString(directory.resolve("libs/core.jar"), "core");
        Files.writeString(directory.resolve("MD5_str.jar"), "main");
        Files.writeString(directory.resolve("transformer.json"), "{}");
        Files.writeString(directory.resolve("ignored.txt"), "ignored");
        var plugin = new ResolvedPlugin(() -> "transformer", "MD5_str", directory, "test");
        String portable = digest("MD5_str.jarmainlibs/core.jarcoretransformer.json{}");
        String windows = digest("libs/core.jarcoreMD5_str.jarmaintransformer.json{}");
        assertEquals("sha256-v2:" + portable, plugin.getContentRevision());
        assertTrue(plugin.matchesContentRevision("sha256:" + windows));
        assertTrue(plugin.matchesContentRevision("sha256:" + portable));
        assertTrue(plugin.matchesContentRevision("sha256-v2:" + portable));
        assertFalse(plugin.matchesContentRevision("sha256-v2:" + windows));
        assertFalse(plugin.matchesContentRevision(null));
        Files.writeString(directory.resolve("libs/core.jar"), "updated");
        var changed = new ResolvedPlugin(() -> "transformer", "MD5_str", directory, "test");
        assertFalse(changed.matchesContentRevision("sha256:" + windows));
        assertFalse(changed.matchesContentRevision("sha256:" + portable));
        assertFalse(changed.matchesContentRevision(plugin.getContentRevision()));
    }

    private static String digest(String bytes) throws Exception {
        return java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(bytes.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
    }
}
