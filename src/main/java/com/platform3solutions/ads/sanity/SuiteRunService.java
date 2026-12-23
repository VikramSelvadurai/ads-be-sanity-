package com.platform3solutions.ads.sanity;

import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.multipart.MultipartFile;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.time.Instant;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

@Service
public class SuiteRunService implements DisposableBean {

    private final Path suiteHome;
    private final ExecutorService workers = Executors.newSingleThreadExecutor(task -> {
        Thread thread = new Thread(task, "ads-be-sanity-run");
        thread.setDaemon(true);
        return thread;
    });
    private final Object gate = new Object();
    private Run current;
    private Process runningProcess;

    public SuiteRunService(@Value("${sanity.home:}") String configuredHome) {
        if (configuredHome != null && !configuredHome.trim().isEmpty()) {
            this.suiteHome = Path.of(configuredHome.trim()).toAbsolutePath().normalize();
        } else {
            this.suiteHome = Path.of("").toAbsolutePath().normalize();
        }
    }

    public Path suiteHome() {
        return suiteHome;
    }

    public Map<String, String> defaults() {
        return DefaultsReader.read(suiteHome);
    }

    public Map<String, Object> start(RunRequest request, MultipartFile metadata, MultipartFile searchImport)
            throws IOException {
        String choice = normalizeChoice(request == null ? null : request.choice);
        if (choice == null && !metadataOnly(request)) {
            throw new IllegalArgumentException(
                    "Select one mode: data, csv, or content");
        }
        if (choice == null) {
            choice = "data";
        }
        if (searchImportPlan(request) && (searchImport == null || searchImport.isEmpty())) {
            throw new IllegalArgumentException("Select a search import file (.zip)");
        }
        Path uploaded = storeMetadata(request, metadata);
        Path searchFile;
        try {
            searchFile = storeSearchImport(request, searchImport);
        } catch (RuntimeException | IOException ex) {
            deleteUpload(uploaded);
            throw ex;
        }
        synchronized (gate) {
            if (current != null && current.running) {
                deleteUpload(uploaded);
                deleteUpload(searchFile);
                throw new IllegalStateException("A run is already in progress");
            }
            Run run = new Run(choice);
            current = run;
            String selected = choice;
            workers.submit(() -> execute(run, request, selected, uploaded, searchFile));
            return status();
        }
    }

    public Map<String, Object> status() {
        synchronized (gate) {
            Map<String, Object> body = new LinkedHashMap<String, Object>();
            if (current == null) {
                body.put("running", false);
                return body;
            }
            body.put("running", current.running);
            body.put("choice", current.choice);
            body.put("startedAt", current.startedAt);
            body.put("exitCode", current.exitCode);
            body.put("summary", current.summary);
            body.put("reportPath", current.reportPath);
            body.put("log", current.log.toString());
            return body;
        }
    }

    public String reportText() throws IOException {
        String path;
        synchronized (gate) {
            path = current == null ? null : current.reportPath;
        }
        if (path == null || path.isEmpty()) {
            return "";
        }
        Path report = Path.of(path).toAbsolutePath().normalize();
        Path reports = suiteHome.resolve("reports").toAbsolutePath().normalize();
        if (!report.startsWith(reports) || !Files.isRegularFile(report)) {
            return "";
        }
        return Files.readString(report, StandardCharsets.UTF_8);
    }

    private void execute(Run run, RunRequest request, String choice, Path metadataFile, Path searchFile) {
        Path screenFile = null;
        try {
            if (!Files.isRegularFile(suiteHome.resolve("AdsBeSanity.java"))) {
                finish(run, 2, "AdsBeSanity.java was not found in " + suiteHome);
                return;
            }
            screenFile = writeScreenFile(request, choice, metadataFile, searchFile);
            String compile = compileSuite();
            if (compile != null) {
                finish(run, 2, compile);
                return;
            }
            List<String> command = new ArrayList<String>();
            command.add(javaBinary("java").toString());
            command.add("AdsBeSanity");
            if (request == null || blank(request.runPlan)) {
                if (request != null && request.dryRun) {
                    command.add("--dry-run");
                }
                if (request != null && request.skipIngestion) {
                    command.add("--skip-ingestion");
                }
                if (request != null && request.skipImport) {
                    command.add("--skip-import");
                }
                if (request != null && request.cleanup) {
                    command.add("--cleanup");
                }
            }
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.directory(suiteHome.toFile());
            builder.redirectErrorStream(true);
            builder.environment().put("ADS_SCREEN_INPUT", screenFile.toString());
            if (request == null || blank(request.baseUrl)) {
                builder.environment().remove("ADS_BASE_URL");
            }
            Process process = builder.start();
            synchronized (gate) {
                runningProcess = process;
            }
            Thread reader = new Thread(() -> readOutput(run, process), "ads-be-sanity-log");
            reader.setDaemon(true);
            reader.start();
            int code = process.waitFor();
            reader.join(5000);
            synchronized (gate) {
                run.exitCode = code;
                run.running = false;
                runningProcess = null;
            }
        } catch (Exception ex) {
            finish(run, 2, ex.getMessage() == null ? ex.toString() : ex.getMessage());
        } finally {
            if (screenFile != null) {
                try {
                    Files.deleteIfExists(screenFile);
                } catch (IOException ignored) {
                    // The next run writes a new file. This copy is removed when the process can.
                }
            }
            deleteUpload(metadataFile);
            deleteUpload(searchFile);
        }
    }

    private void readOutput(Run run, Process process) {
        try (BufferedReader reader = new BufferedReader(
                new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8))) {
            String line;
            while ((line = reader.readLine()) != null) {
                synchronized (gate) {
                    if (run.log.length() > 0) {
                        run.log.append('\n');
                    }
                    run.log.append(line);
                    if (run.log.length() > 20000) {
                        run.log.delete(0, run.log.length() - 16000);
                    }
                    if (line.startsWith("Report ")) {
                        run.reportPath = line.substring("Report ".length()).trim();
                    }
                    if (line.contains(" passed, ") && line.contains(" failed, ")) {
                        run.summary = line.trim();
                    }
                }
            }
        } catch (IOException ex) {
            synchronized (gate) {
                run.log.append("\nlog read failed");
            }
        }
    }

    private String compileSuite() throws IOException, InterruptedException {
        Process compile = new ProcessBuilder(
                javaBinary("javac").toString(),
                "-encoding",
                "UTF-8",
                "AdsBeSanity.java")
                .directory(suiteHome.toFile())
                .redirectErrorStream(true)
                .start();
        String output = new String(compile.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        int code = compile.waitFor();
        if (code == 0) {
            return null;
        }
        return "javac failed\n" + output;
    }

    private Path storeMetadata(RunRequest request, MultipartFile metadata) throws IOException {
        if (metadata == null || metadata.isEmpty() || importPlan(request)) {
            return null;
        }
        String original = metadata.getOriginalFilename();
        String base = original == null ? "metadata.json" : Path.of(original.replace('\\', '/')).getFileName().toString();
        String lower = base.toLowerCase(Locale.ROOT);
        if (!lower.endsWith(".json") && !lower.endsWith(".zip")) {
            throw new IllegalArgumentException("Metadata file must be a .json or .zip file");
        }
        String cleaned = base.replaceAll("[^A-Za-z0-9._-]", "_");
        if (cleaned.isBlank() || ".".equals(cleaned) || "..".equals(cleaned)) {
            cleaned = lower.endsWith(".zip") ? "metadata.zip" : "metadata.json";
        }
        Path dir = Files.createTempDirectory("ads-be-sanity-metadata-");
        Path target = dir.resolve(cleaned);
        metadata.transferTo(target);
        return target;
    }

    private Path storeSearchImport(RunRequest request, MultipartFile searchImport) throws IOException {
        if (searchImport == null || searchImport.isEmpty() || !searchImportPlan(request)) {
            return null;
        }
        String original = searchImport.getOriginalFilename();
        String base = original == null ? "search-import.zip" : Path.of(original.replace('\\', '/')).getFileName().toString();
        if (!base.toLowerCase(Locale.ROOT).endsWith(".zip")) {
            throw new IllegalArgumentException("Search import file must be a .zip file");
        }
        String cleaned = base.replaceAll("[^A-Za-z0-9._-]", "_");
        if (cleaned.isBlank() || ".".equals(cleaned) || "..".equals(cleaned) || !cleaned.toLowerCase(Locale.ROOT).endsWith(".zip")) {
            cleaned = "search-import.zip";
        }
        Path dir = Files.createTempDirectory("ads-be-sanity-search-");
        Path target = dir.resolve(cleaned);
        searchImport.transferTo(target);
        return target;
    }

    private static void deleteUpload(Path uploaded) {
        if (uploaded == null) {
            return;
        }
        try {
            Files.deleteIfExists(uploaded);
            Path parent = uploaded.getParent();
            if (parent != null) {
                String folder = parent.getFileName().toString();
                if (folder.startsWith("ads-be-sanity-metadata-") || folder.startsWith("ads-be-sanity-search-")) {
                    Files.deleteIfExists(parent);
                }
            }
        } catch (IOException ignored) {
            // The next run stores a new copy. This file is removed when the process can.
        }
    }

    private static boolean metadataOnly(RunRequest request) {
        return request != null && "create-metadata".equals(blank(request.runPlan) ? "" : request.runPlan.trim());
    }

    private static boolean importPlan(RunRequest request) {
        String plan = request == null || blank(request.runPlan) ? "" : request.runPlan.trim().toLowerCase(Locale.ROOT);
        return plan.startsWith("import-");
    }

    private static boolean searchImportPlan(RunRequest request) {
        String plan = request == null || blank(request.runPlan) ? "" : request.runPlan.trim().toLowerCase(Locale.ROOT);
        return "create-metadata-search-import-ingest".equals(plan);
    }

    private Path writeScreenFile(RunRequest request, String choice, Path metadataFile, Path searchFile) throws IOException {
        RunRequest safe = request == null ? new RunRequest() : request;
        StringBuilder body = new StringBuilder();
        line(body, "ADS_HOST", text(safe.host, "ads-gcp.platform3solutions.com"));
        if (!blank(safe.baseUrl)) {
            line(body, "ADS_BASE_URL", apiRoot(safe.baseUrl));
        }
        line(body, "ADS_USERNAME", text(safe.username, ""));
        if (!blank(safe.password)) {
            line(body, "ADS_PASSWORD", safe.password);
        }
        line(body, "INGESTION_PROFILE_NAME", text(safe.profileName, ""));
        line(body, "ADS_GROUP_NAME", text(safe.groupName, "ADP_GROUP_SUPER_ADMINISTRATOR"));
        line(body, "ADS_INGESTION_CHOICE", choice);
        line(body, "ADS_INGESTION_LEVEL", dataLevel(safe));
        line(body, "ADS_SCHEMA", text(safe.schema, ""));
        line(body, "ADS_TABLE", text(safe.table, ""));
        line(body, "ADS_SOURCE_PATH", text(safe.sourcePath, ""));
        if (!blank(safe.runPlan)) {
            line(body, "ADS_RUN_PLAN", safe.runPlan.trim());
        }
        if (metadataFile != null) {
            line(body, "ADS_METADATA_UPLOAD", metadataFile.toAbsolutePath().toString());
        }
        if (searchFile != null) {
            line(body, "ADS_SEARCH_IMPORT", searchFile.toAbsolutePath().toString());
        }
        Path file = Files.createTempFile("ads-be-sanity-screen-", ".env");
        Files.writeString(file, body.toString(), StandardCharsets.UTF_8);
        try {
            Files.setPosixFilePermissions(file, EnumSet.of(
                    PosixFilePermission.OWNER_READ,
                    PosixFilePermission.OWNER_WRITE));
        } catch (UnsupportedOperationException ignored) {
            // Non-posix filesystems keep the temp directory default.
        }
        return file;
    }

    private static String dataLevel(RunRequest request) {
        if (request != null && !blank(request.table)) {
            return "table";
        }
        if (request != null && !blank(request.schema)) {
            return "schema";
        }
        return "application";
    }

    private static String apiRoot(String raw) {
        String value = raw == null ? "" : raw.trim();
        int hash = value.indexOf('#');
        if (hash >= 0) {
            value = value.substring(0, hash);
        }
        int query = value.indexOf('?');
        if (query >= 0) {
            value = value.substring(0, query);
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        if (value.toLowerCase(Locale.ROOT).endsWith("/login")) {
            value = value.substring(0, value.length() - "/login".length());
        }
        while (value.endsWith("/")) {
            value = value.substring(0, value.length() - 1);
        }
        return value;
    }

    private static void line(StringBuilder body, String key, String value) {
        String safe = value == null ? "" : value.replace("\r", "").replace("\n", "");
        body.append(key).append('=').append(safe).append('\n');
    }

    private void finish(Run run, int code, String message) {
        synchronized (gate) {
            if (message != null && !message.isEmpty()) {
                if (run.log.length() > 0) {
                    run.log.append('\n');
                }
                run.log.append(message);
            }
            run.exitCode = code;
            run.running = false;
            runningProcess = null;
        }
    }

    private static String normalizeChoice(String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if (value.isEmpty()) {
            return null;
        }
        if ("4".equals(value) || "all".equals(value)) {
            return "all";
        }
        boolean data = false;
        boolean csv = false;
        boolean content = false;
        boolean search = false;
        for (String part : value.split("[,+]")) {
            String token = part.trim();
            if (token.isEmpty()) {
                continue;
            }
            if ("1".equals(token) || "data".equals(token)) {
                data = true;
            } else if ("2".equals(token) || "csv".equals(token)) {
                csv = true;
            } else if ("3".equals(token) || "content".equals(token)) {
                content = true;
            } else if ("5".equals(token) || "search".equals(token)) {
                search = true;
            } else if ("4".equals(token) || "all".equals(token)) {
                return "all";
            } else {
                return null;
            }
        }
        if (!data && !csv && !content && !search) {
            return null;
        }
        if (data && csv && content && search) {
            return "all";
        }
        StringBuilder chosen = new StringBuilder();
        appendMode(chosen, data, "data");
        appendMode(chosen, csv, "csv");
        appendMode(chosen, content, "content");
        appendMode(chosen, search, "search");
        return chosen.toString();
    }

    private static void appendMode(StringBuilder chosen, boolean include, String name) {
        if (!include) {
            return;
        }
        if (chosen.length() > 0) {
            chosen.append(',');
        }
        chosen.append(name);
    }

    private static Path javaBinary(String name) {
        Path binary = Path.of(System.getProperty("java.home"), "bin", name);
        if (Files.isExecutable(binary)) {
            return binary;
        }
        return Path.of(name);
    }

    private static String text(String value, String fallback) {
        if (value == null || value.trim().isEmpty()) {
            return fallback;
        }
        return value.trim();
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }

    @Override
    public void destroy() {
        synchronized (gate) {
            if (runningProcess != null) {
                runningProcess.destroy();
            }
        }
        workers.shutdownNow();
    }

    private static final class Run {
        private final String choice;
        private final String startedAt = Instant.now().toString();
        private final StringBuilder log = new StringBuilder();
        private volatile boolean running = true;
        private volatile Integer exitCode;
        private volatile String summary = "";
        private volatile String reportPath = "";

        private Run(String choice) {
            this.choice = choice;
        }
    }
}
