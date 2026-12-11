package com.platform3solutions.ads.sanity;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

final class DefaultsReader {

    private DefaultsReader() {
    }

    static Map<String, String> read(Path suiteHome) {
        Map<String, String> file = new LinkedHashMap<String, String>();
        load(file, Path.of("ads-be-sanity.env"));
        load(file, suiteHome.resolve("ads-be-sanity.env"));
        Map<String, String> defaults = new LinkedHashMap<String, String>();
        defaults.put("host", pick(file, "ADS_HOST", "ads-gcp.platform3solutions.com"));
        defaults.put("baseUrl", pick(file, "ADS_BASE_URL", ""));
        defaults.put("username", pick(file, "ADS_USERNAME", ""));
        defaults.put("profileName", pick(file, "INGESTION_PROFILE_NAME", ""));
        defaults.put("groupName", pick(file, "ADS_GROUP_NAME", "ADP_GROUP_SUPER_ADMINISTRATOR"));
        defaults.put("choice", pick(file, "ADS_INGESTION_CHOICE", "all"));
        defaults.put("level", normalizeLevel(pick(file, "ADS_INGESTION_LEVEL", "table")));
        defaults.put("schema", pick(file, "ADS_SCHEMA", ""));
        defaults.put("table", pick(file, "ADS_TABLE", ""));
        defaults.put("sourcePath", pick(file, "ADS_SOURCE_PATH", ""));
        defaults.put("passwordSet", blank(pick(file, "ADS_PASSWORD", "")) ? "false" : "true");
        return defaults;
    }

    private static void load(Map<String, String> values, Path path) {
        if (!Files.isRegularFile(path)) {
            return;
        }
        List<String> lines;
        try {
            lines = Files.readAllLines(path, StandardCharsets.UTF_8);
        } catch (IOException ex) {
            return;
        }
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.isEmpty() || trimmed.startsWith("#")) {
                continue;
            }
            if (trimmed.startsWith("export ")) {
                trimmed = trimmed.substring(7).trim();
            }
            int split = trimmed.indexOf('=');
            if (split <= 0) {
                continue;
            }
            String key = trimmed.substring(0, split).trim();
            String raw = trimmed.substring(split + 1).trim();
            if ((raw.startsWith("\"") && raw.endsWith("\"")) || (raw.startsWith("'") && raw.endsWith("'"))) {
                raw = raw.substring(1, raw.length() - 1);
            }
            values.put(key, raw);
        }
    }

    private static String pick(Map<String, String> file, String key, String fallback) {
        String fromProcess = System.getenv(key);
        if (!blank(fromProcess)) {
            return fromProcess.trim();
        }
        String fromFile = file.get(key);
        if (!blank(fromFile)) {
            return fromFile.trim();
        }
        return fallback;
    }

    private static String normalizeLevel(String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(java.util.Locale.ROOT);
        if ("schema".equals(value) || "application".equals(value) || "table".equals(value)) {
            return value;
        }
        return "table";
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }
}
