package com.jdragon.aggregation.pluginloader.runtime;

import com.jdragon.aggregation.pluginloader.type.IPluginType;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Comparator;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Immutable plugin location resolved by the runtime integration.
 * The identity is opaque to the class loader and only separates revisions.
 */
public final class ResolvedPlugin {
    private final IPluginType pluginType;
    private final String pluginName;
    private final Path directory;
    private final String identity;
    private volatile String contentRevision;
    private volatile String windowsRevision;
    private static final String CURRENT_PREFIX = "sha256-v2:";

    public ResolvedPlugin(IPluginType pluginType, String pluginName, Path directory, String identity) {
        this.pluginType = Objects.requireNonNull(pluginType, "pluginType");
        this.pluginName = requireText(pluginName, "pluginName");
        this.directory = Objects.requireNonNull(directory, "directory").toAbsolutePath().normalize();
        this.identity = requireText(identity, "identity");
    }

    public IPluginType getPluginType() {
        return pluginType;
    }

    public String getPluginName() {
        return pluginName;
    }

    public Path getDirectory() {
        return directory;
    }

    public String getIdentity() {
        return identity;
    }

    /** The content revision belongs to the resolved plugin pinned by a runtime session. */
    public String getContentRevision() {
        String revision = contentRevision;
        if (revision != null) return revision;
        synchronized (this) {
            if (contentRevision == null) contentRevision = CURRENT_PREFIX + computeDigest(false);
            return contentRevision;
        }
    }

    /** Legacy pins used native path order. Compare only a digest of the same resolved files. */
    public boolean matchesContentRevision(String pinned) {
        if (pinned == null) return false;
        String current = getContentRevision();
        if (current.equals(pinned)) return true;
        if (!pinned.startsWith("sha256:") || pinned.length() != 71) return false;
        if (pinned.equals("sha256:" + current.substring(CURRENT_PREFIX.length()))) return true;
        if (windowsRevision == null) {
            synchronized (this) {
                if (windowsRevision == null) windowsRevision = "sha256:" + computeDigest(true);
            }
        }
        return windowsRevision.equals(pinned);
    }

    private String relativeName(Path file) {
        return directory.relativize(file).toString().replace('\\', '/');
    }

    private String computeDigest(boolean legacyWindows) {
        String descriptor = pluginType.getName() + ".json";
        try (var files = Files.walk(directory)) {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] buffer = new byte[65536];
            // Sort portable relative names before hashing. Preserve v1's path/content byte stream.
            Comparator<Path> order = legacyWindows
                    ? Comparator.comparing(p -> relativeName(p).replace('/', '\\'), String.CASE_INSENSITIVE_ORDER)
                    : Comparator.comparing(this::relativeName);
            for (Path file : files.filter(Files::isRegularFile)
                    .filter(p -> p.toString().endsWith(".jar") || p.getFileName().toString().equals(descriptor))
                    .sorted(order).toList()) {
                digest.update(relativeName(file).getBytes(StandardCharsets.UTF_8));
                try (InputStream input = Files.newInputStream(file)) {
                    for (int count; (count = input.read(buffer)) != -1; ) digest.update(buffer, 0, count);
                }
            }
            return HexFormat.of().formatHex(digest.digest());
        } catch (IOException ex) {
            throw new UncheckedIOException("Unable to read plugin revision", ex);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    public String getCoordinate() {
        return pluginType.getName() + "/" + pluginName;
    }

    public String getRuntimeKey() {
        return getCoordinate() + "@" + identity;
    }

    private static String requireText(String value, String name) {
        if (value == null || value.trim().isEmpty()) {
            throw new IllegalArgumentException(name + " must not be blank");
        }
        return value.trim();
    }
}
