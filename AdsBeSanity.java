import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * ADS backend sanity runner.
 *
 * One JDK is enough. No Maven, Gradle, or pip.
 * Compile and run from this directory:
 *
 *   javac AdsBeSanity.java
 *   java AdsBeSanity
 *
 * Before any ingestion call the script asks which mode to run and, for ingest data,
 * the source path, schema, and table. CSV and content use the files under Test_suite.
 * Levels run table, then schema, then application. Content is application only.
 * Each run writes reports/ads-be-sanity-timestamp.txt with the cases, inputs, and failure reasons.
 *
 * Host comes from the environment. ADS_BASE_URL wins when it is set.
 * Otherwise the script builds https://$ADS_HOST (default ads-gcp.platform3solutions.com).
 *
 * Copy ads-be-sanity.env.example to ads-be-sanity.env and fill the passwords there.
 * Existing process environment values win over the env file.
 * ADS_SCREEN_INPUT, when set, is a properties file whose keys win over both.
 * The screen writes that file so a blank table or schema is kept for that run.
 *
 * APIs match the current ADS controllers:
 *   POST /v1/core-system/oauth/sign-in
 *   POST /v1/core-system/oauth/refresh-token
 *   POST /v1/core-system/application          multipart request + file
 *   POST /v1/ingestion-system/ingestion/pre-validation
 *   POST /v1/job-service/system-management/job/trigger
 *   POST /v1/core-system/application/import
 *   POST /v1/search-service/application/advance-search/import-search
 *   GET  /v1/job-service/status-monitoring/{id}
 *   DELETE /v1/core-system/application/{id}
 *
 * ADS_GROUP_NAME is matched to ADS_USER_GROUP.name (UserGroupEntity). The groups API
 * returns that row's id as groupId. ADP_GROUP_SUPER_ADMINISTRATOR is the seeded name.
 * INGESTION_PROFILE_NAME is matched to ADS_PROFILE.name (ProfileEntity). That row
 * supplies the profile id and storageType. The storage policy is the live policy
 * whose storage type equals the profile storage type, preferring the default tier.
 * GROUP_ID, POLICY_ID, DEFAULT_STORAGE_NAME, and INGESTION_PROFILE_ID are not read.
 * INGEST_CSV in the prompt is the enum INGEST_CSV_DATA.
 */
public final class AdsBeSanity {

    private static final String DEFAULT_HOST = "ads-gcp.platform3solutions.com";
    private static final int MAX_NAME = 30;
    private static final DateTimeFormatter REPORT_TIME =
            DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC);
    private static final DateTimeFormatter REPORT_FILE =
            DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss-SSS").withZone(ZoneOffset.UTC);
    private static final Pattern JSON_STRING =
            Pattern.compile("\"([A-Za-z0-9_]+)\"\\s*:\\s*\"([^\"]*)\"");

    private final Config config;
    private final HttpClient http;
    private final List<Step> steps = new ArrayList<Step>();
    private String accessToken;
    private String refreshToken;
    private String applicationId;
    private String applicationName;
    private final List<String> createdApplicationIds = new ArrayList<String>();
    private String runChoice = "all";
    private String dataSchema = "";
    private String dataTable = "";
    private String dataSource = "";
    private String createdDataApplicationName = "";
    private String importedApplicationName;
    private String importedApplicationId;
    private String importJobName;
    private int callTimeoutSeconds;
    private BufferedReader consoleInput;
    private String resolvedGroupId;
    private String resolvedProfileId;
    private String resolvedPolicyId;
    private String resolvedPolicyName;
    private String resolvedStorageType;
    private Instant startedAt = Instant.now();

    private AdsBeSanity(Config config) {
        this.config = config;
        this.callTimeoutSeconds = config.timeoutSeconds;
        HttpClient.Builder builder = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(config.timeoutSeconds))
                .followRedirects(HttpClient.Redirect.NORMAL);
        this.http = builder.build();
    }

    public static void main(String[] args) {
        Args parsed = Args.parse(args);
        if (parsed.help) {
            System.out.println(Args.usage());
            return;
        }
        Config config;
        try {
            config = Config.load(parsed);
        } catch (IllegalArgumentException ex) {
            System.err.println("CONFIG FAIL  " + ex.getMessage());
            System.err.println(Args.usage());
            Path report = writeConfigReport(ex.getMessage());
            if (report != null) {
                System.err.println("Report " + report.toAbsolutePath());
            }
            System.exit(2);
            return;
        }
        int code = new AdsBeSanity(config).run();
        System.exit(code);
    }

    private int run() {
        startedAt = Instant.now();
        if (notBlank(config.runPlan)) {
            return runSelectedPlan();
        }
        chooseRun();
        log("ADS host " + config.baseUrl);
        log("choice " + runChoice + "  dryRun " + config.dryRun);
        authenticate();
        if (failed("authenticate")) {
            printSummary();
            return 1;
        }
        resolveLiveReferences();
        if (failed("resolveLiveReferences")) {
            printSummary();
            return 1;
        }
        Path metadataFile = metadataFile();
        uploadMetadataCase(fileLabel(metadataFile), metadataFile);
        uploadMetadataCase(
                "MultipleSchema",
                suiteFile("Multi_schmea_metadata_Upload", "MultipleSchema.zip"));
        if (wants("data")) {
            runDataIngestion();
        }
        if (wants("csv")) {
            runCsvIngestion();
        }
        if (wants("content")) {
            runContentIngestion();
        }
        if (wants("search")) {
            runSearches();
        }
        if (config.cleanup) {
            cleanup();
        }
        printSummary();
        return failedAny() ? 1 : 0;
    }

    private int runSelectedPlan() {
        String plan = config.runPlan;
        runChoice = config.ingestionChoice;
        boolean ingest = plan.contains("ingest");
        boolean searchImport = "create-metadata-search-import-ingest".equals(plan);
        boolean search = plan.contains("search") && !searchImport;
        boolean retention = plan.contains("retention");
        boolean purge = plan.contains("purge");
        boolean create = plan.startsWith("create-");
        boolean importApp = plan.startsWith("import-");
        dataSource = config.sourcePath == null ? "" : config.sourcePath;
        dataSchema = config.schema == null ? "" : config.schema;
        dataTable = config.table == null ? "" : config.table;
        System.out.println("Run option: " + planLabel(plan));
        if (ingest && planRunsData()) {
            System.out.println("Data level: " + dataLevelLabel());
        }
        log("ADS host " + config.baseUrl);
        log("plan " + plan + "  dryRun " + config.dryRun);
        authenticate();
        if (failed("authenticate")) {
            printSummary();
            return 1;
        }
        resolveLiveReferences();
        if (failed("resolveLiveReferences")) {
            printSummary();
            return 1;
        }
        if (create) {
            runCreatedDataIngestion(ingest && planRunsData(), searchImport);
            if (ingest && wants("csv")) {
                runCsvIngestion();
            }
            if (ingest && wants("content")) {
                runContentIngestion();
            }
        }
        if (importApp) {
            importApplication();
            if (!failed("importApplication")) {
                waitForImport();
            }
            if (ingest && planRunsData()) {
                String level = dataLevelLabel();
                if (failed("importApplication") || failed("waitForImport") || blank(importedApplicationName)) {
                    record("ingest_import_" + level, false, "import did not complete");
                } else {
                    ingestData("ingest_import_" + level, level, importedApplicationName);
                }
            }
            runSearches();
        }
        if (search) {
            record("create_search", false, "Search creation is not called by this suite yet");
        }
        if (retention) {
            record("apply_retention", false, "Apply retention is not called by this suite yet");
        }
        if (purge) {
            record("create_purge_policy", false, "Create purge dispose policy is not called by this suite yet");
            record("dispose_purge", false, "Dispose purge is not called by this suite yet");
        }
        if (config.cleanup) {
            cleanup();
        }
        printSummary();
        return failedAny() ? 1 : 0;
    }

    private boolean planRunsData() {
        return wants("data") || (!wants("csv") && !wants("content"));
    }

    private static String planLabel(String plan) {
        if ("create-metadata".equals(plan)) {
            return "Application creation + metadata upload";
        }
        if ("create-metadata-ingest".equals(plan)) {
            return "Application creation + metadata upload + Ingestion";
        }
        if ("create-metadata-search-import-ingest".equals(plan)) {
            return "Application creation + metadata upload + Search_Import + Ingestion";
        }
        if ("create-metadata-ingest-search".equals(plan)) {
            return "Application creation + metadata upload + Ingestion + Search creation";
        }
        if ("create-metadata-ingest-search-retention".equals(plan)) {
            return "Application creation + metadata upload + Ingestion + Search creation + Apply retention";
        }
        if ("create-metadata-ingest-search-retention-purge".equals(plan)) {
            return "Application creation + metadata upload + Ingestion + Search creation + Apply retention + Create purge dispose policy + Dispose purge";
        }
        if ("import-ingest".equals(plan)) {
            return "Application import (with metadata and Search TPCH) + Ingestion";
        }
        if ("import-ingest-retention".equals(plan)) {
            return "Application import (with metadata and Search TPCH) + Ingestion + Apply retention";
        }
        if ("import-ingest-retention-purge".equals(plan)) {
            return "Application import (with metadata and Search TPCH) + Ingestion + Apply retention + Create purge dispose policy + Dispose purge";
        }
        return plan;
    }

    private static String normalizePlan(String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if (value.isEmpty()) {
            return "";
        }
        if ("create-metadata".equals(value)
                || "create-metadata-ingest".equals(value)
                || "create-metadata-search-import-ingest".equals(value)
                || "create-metadata-ingest-search".equals(value)
                || "create-metadata-ingest-search-retention".equals(value)
                || "create-metadata-ingest-search-retention-purge".equals(value)
                || "import-ingest".equals(value)
                || "import-ingest-retention".equals(value)
                || "import-ingest-retention-purge".equals(value)) {
            return value;
        }
        throw new IllegalArgumentException(
                "ADS_RUN_PLAN must be one of create-metadata, create-metadata-ingest, "
                        + "create-metadata-search-import-ingest, "
                        + "create-metadata-ingest-search, create-metadata-ingest-search-retention, "
                        + "create-metadata-ingest-search-retention-purge, import-ingest, "
                        + "import-ingest-retention, import-ingest-retention-purge");
    }

    private void chooseRun() {
        System.out.println("Metadata upload uses both folders:");
        System.out.println("  1  Metadata_Upload/" + metadataFile().getFileName());
        System.out.println("  2  Multi_schmea_metadata_Upload/MultipleSchema.zip");
        System.out.println("Ingestion mode:");
        System.out.println("  1  Ingest data     create, upload metadata, then ingest the chosen level");
        System.out.println("  2  Ingest csv      table, then schema, then application");
        System.out.println("  3  Ingest content  application only");
        System.out.println("  4  All modes");
        System.out.println("  5  Search          every saved search on the imported application");
        System.out.println("  Combine with commas. Example: 1,5 runs ingest data, then search.");
        String entered = ask("Choice [" + config.ingestionChoice + "]", config.ingestionChoice);
        try {
            runChoice = normalizeChoice(entered);
        } catch (IllegalArgumentException ex) {
            System.err.println(ex.getMessage());
            System.exit(2);
        }
        if (wants("data")) {
            System.out.println("Ingest data creates an application, uploads metadata, then ingests one level.");
            System.out.println("A table name selects table level. An empty table with a schema selects schema level.");
            System.out.println("Application import plus ingestion is a separate case.");
            dataSource = ask("Source path [" + show(config.sourcePath) + "]", config.sourcePath);
            dataSchema = ask("Schema name [" + show(config.schema) + "]", config.schema);
            dataTable = ask("Table name [" + show(config.table) + "]", config.table);
            System.out.println("Data level: " + dataLevelLabel());
        }
        if (wants("csv")) {
            Path tableCsv = csvUpload("table");
            System.out.println("Ingest csv files, in order:");
            System.out.println("  table        " + tableCsv.getFileName() + "  schema " + schemaName(csvMetadata("table"))
                    + "  table " + tableFromCsv(tableCsv));
            System.out.println("  schema       " + csvUpload("schema").getFileName()
                    + "  schema " + schemaName(csvMetadata("schema")));
            System.out.println("  application  " + csvUpload("application").getFileName());
        }
        if (wants("content")) {
            System.out.println("Ingest content is application only: "
                    + suiteFile("App_level_Content_Ingestion", "BLOB.zip").getFileName());
        }
        if (wants("search")) {
            System.out.println("Search uses the application imported from Import_Application/Tpch.zip.");
            System.out.println("Each saved search runs once as a normal query and once as a background search.");
        }
    }

    private static String normalizeChoice(String raw) {
        String value = raw == null ? "" : raw.trim().toLowerCase(Locale.ROOT);
        if (value.isEmpty() || "4".equals(value) || "all".equals(value) || "all modes".equals(value)) {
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
            if ("1".equals(token) || "data".equals(token) || "ingest data".equals(token)) {
                data = true;
            } else if ("2".equals(token) || "csv".equals(token) || "ingest csv".equals(token)) {
                csv = true;
            } else if ("3".equals(token) || "content".equals(token) || "ingest content".equals(token)) {
                content = true;
            } else if ("5".equals(token) || "search".equals(token)) {
                search = true;
            } else if ("4".equals(token) || "all".equals(token) || "all modes".equals(token)) {
                return "all";
            } else {
                throw new IllegalArgumentException(
                        "ADS_INGESTION_CHOICE must be all, or a combination of data, csv, content, and search");
            }
        }
        if (data && csv && content && search) {
            return "all";
        }
        StringBuilder chosen = new StringBuilder();
        appendMode(chosen, data, "data");
        appendMode(chosen, csv, "csv");
        appendMode(chosen, content, "content");
        appendMode(chosen, search, "search");
        if (chosen.length() == 0) {
            throw new IllegalArgumentException(
                    "ADS_INGESTION_CHOICE must be all, or a combination of data, csv, content, and search");
        }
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

    private boolean wants(String mode) {
        if ("all".equals(runChoice)) {
            return true;
        }
        for (String part : runChoice.split(",")) {
            if (mode.equals(part)) {
                return true;
            }
        }
        return false;
    }

    private String ask(String prompt, String fallback) {
        String shown = fallback == null ? "" : fallback;
        System.out.println(prompt);
        if (System.console() == null) {
            System.out.println(shown);
            return shown;
        }
        try {
            String line = reader().readLine();
            if (line == null || line.trim().isEmpty()) {
                return shown;
            }
            return line.trim();
        } catch (IOException ex) {
            return shown;
        }
    }

    private BufferedReader reader() {
        if (consoleInput == null) {
            consoleInput = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));
        }
        return consoleInput;
    }

    private void uploadMetadataCase(String label, Path file) {
        if (!createNamed("create_metadata_" + label, "Meta" + label)) {
            record("upload_metadata_" + label, false, "application was not created");
            record("wait_metadata_" + label, false, "application was not created");
            return;
        }
        String jobId = uploadMetadata("upload_metadata_" + label, file);
        if (jobId == null) {
            record("wait_metadata_" + label, false, "metadata upload was not accepted");
            return;
        }
        waitForBackgroundJob("wait_metadata_" + label, jobId);
    }

    private void runDataIngestion() {
        runCreatedDataIngestion();
        runImportIngestion();
    }

    private void runCreatedDataIngestion() {
        runCreatedDataIngestion(true, false);
    }

    private void runCreatedDataIngestion(boolean includeIngest) {
        runCreatedDataIngestion(includeIngest, false);
    }

    private void runCreatedDataIngestion(boolean includeIngest, boolean importSearches) {
        List<String> levels = dataLevels();
        if (!createNamed("create_data", "Data")) {
            record("upload_data", false, "application was not created");
            record("wait_data", false, "application was not created");
            if (importSearches) {
                record("import_search", false, "application was not created");
            }
            if (includeIngest) {
                for (String level : levels) {
                    record("ingest_data_" + level, false, "application was not created");
                }
            }
            return;
        }
        createdDataApplicationName = applicationName;
        String jobId = uploadMetadata("upload_data", metadataFile());
        if (jobId == null) {
            record("wait_data", false, "metadata upload was not accepted");
            if (importSearches) {
                record("import_search", false, "metadata upload was not accepted");
            }
            if (includeIngest) {
                for (String level : levels) {
                    record("ingest_data_" + level, false, "metadata upload was not accepted");
                }
            }
            return;
        }
        if (!waitForBackgroundJob("wait_data", jobId)) {
            if (importSearches) {
                record("import_search", false, "metadata upload did not complete");
            }
            if (includeIngest) {
                for (String level : levels) {
                    record("ingest_data_" + level, false, "metadata upload did not complete");
                }
            }
            return;
        }
        if (importSearches && !importAdvanceSearches()) {
            if (includeIngest) {
                for (String level : levels) {
                    record("ingest_data_" + level, false, "search import did not complete");
                }
            }
            return;
        }
        if (!includeIngest) {
            return;
        }
        if (config.skipIngestion) {
            for (String level : levels) {
                record("ingest_data_" + level, true, "skipped");
            }
            return;
        }
        for (String level : levels) {
            ingestData("ingest_data_" + level, level, createdDataApplicationName);
        }
    }

    private boolean importAdvanceSearches() {
        Path file = blank(config.searchImport) ? null : Path.of(config.searchImport);
        if (file == null || !Files.isRegularFile(file)) {
            record("import_search", false, "Search import file is missing");
            return false;
        }
        if (blank(applicationId)) {
            record("import_search", false, "application id is missing");
            return false;
        }
        String contentType = file.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".zip")
                ? "application/zip"
                : "application/octet-stream";
        HttpResult result = multipart(
                "POST",
                "/v1/search-service/application/advance-search/import-search?applicationId=" + query(applicationId),
                form().file("file", file, contentType));
        if (config.dryRun) {
            record("import_search", true, file.getFileName() + " dry-run");
            return true;
        }
        if (!result.ok()) {
            record("import_search", false, file.getFileName() + " " + result.summary());
            return false;
        }
        boolean passed = true;
        String detail = importReportDetail(result.body);
        if (detail.startsWith("failed")) {
            passed = false;
            detail = detail.substring("failed ".length());
        }
        record("import_search", passed, detail);
        return passed;
    }

    private static String importReportDetail(String body) {
        List<String> rows = objectsWithField(body, "searchName");
        if (rows.isEmpty()) {
            return "failed response has no importReport";
        }
        int imported = 0;
        List<String> failures = new ArrayList<String>();
        for (String row : rows) {
            String name = jsonField(row, "searchName");
            String status = jsonField(row, "status");
            String message = jsonField(row, "message");
            if ("success".equalsIgnoreCase(status == null ? "" : status.trim())) {
                imported++;
            } else {
                failures.add(show(name) + " " + show(status) + (blank(message) ? "" : " " + message));
            }
        }
        if (failures.isEmpty()) {
            return imported + " searches imported";
        }
        return "failed " + imported + " imported, " + failures.size() + " failed: " + clip(String.join("; ", failures));
    }

    private void runImportIngestion() {
        if (config.skipImport) {
            record("importApplication", true, "skipped");
            record("waitForImport", true, "skipped");
            return;
        }
        importApplication();
        if (!failed("importApplication")) {
            waitForImport();
        }
        List<String> levels = dataLevels();
        if (config.skipIngestion) {
            for (String level : levels) {
                record("ingest_import_" + level, true, "skipped");
            }
            return;
        }
        if (failed("importApplication") || failed("waitForImport") || blank(importedApplicationName)) {
            for (String level : levels) {
                record("ingest_import_" + level, false, "import did not complete");
            }
            return;
        }
        for (String level : levels) {
            ingestData("ingest_import_" + level, level, importedApplicationName);
        }
    }

    private List<String> dataLevels() {
        List<String> levels = new ArrayList<String>();
        levels.add(dataLevelLabel());
        return levels;
    }

    private String dataLevelLabel() {
        if (notBlank(dataTable)) {
            return "table";
        }
        if (notBlank(dataSchema)) {
            return "schema";
        }
        return "application";
    }

    private void runCsvIngestion() {
        for (String level : new String[] {"table", "schema", "application"}) {
            runFileIngestion(
                    "csv_" + level,
                    "Csv" + level,
                    "INGEST_CSV_DATA",
                    level,
                    csvMetadata(level),
                    csvUpload(level),
                    "application".equals(level) ? "" : schemaName(csvMetadata(level)),
                    "table".equals(level) ? tableFromCsv(csvUpload(level)) : "");
        }
    }

    private void runContentIngestion() {
        runFileIngestion(
                "content_application",
                "Content",
                "INGEST_CONTENT",
                "application",
                suiteFile("App_level_Content_Ingestion", "CLAIM_SYS_NEW.json"),
                suiteFile("App_level_Content_Ingestion", "BLOB.zip"),
                "",
                "");
    }

    private void runFileIngestion(
            String label,
            String namePrefix,
            String mode,
            String level,
            Path metadata,
            Path upload,
            String schema,
            String table) {
        if (!createNamed("create_" + label, namePrefix)) {
            record("upload_" + label, false, "application was not created");
            record("wait_" + label, false, "application was not created");
            record("ingest_" + label, false, "application was not created");
            return;
        }
        String jobId = uploadMetadata("upload_" + label, metadata);
        if (jobId == null) {
            record("wait_" + label, false, "metadata upload was not accepted");
            record("ingest_" + label, false, "metadata upload was not accepted");
            return;
        }
        if (!waitForBackgroundJob("wait_" + label, jobId)) {
            record("ingest_" + label, false, "metadata upload did not complete");
            return;
        }
        if (config.skipIngestion) {
            record("ingest_" + label, true, "skipped");
            return;
        }
        ingestFile(label, mode, level, schema, table, upload);
    }

    private void authenticate() {
        if (config.dryRun && blank(config.authToken) && (blank(config.username) || blank(config.password))) {
            accessToken = "dry-run";
            record("authenticate", true, "dry-run, no credentials sent");
            return;
        }
        if (notBlank(config.authToken)) {
            accessToken = config.authToken;
            Step check = validateToken("token");
            if (check.pass) {
                record("authenticate", true, "ADS_AUTH_TOKEN accepted");
                return;
            }
            if (notBlank(config.username) && notBlank(config.password)) {
                log("token rejected, signing in with ADS_USERNAME");
            } else {
                record("authenticate", false, check.detail);
                return;
            }
        }
        if (blank(config.username) || blank(config.password)) {
            record("authenticate", false, "Set ADS_AUTH_TOKEN or ADS_USERNAME and ADS_PASSWORD");
            return;
        }
        String body = signInBody();
        HttpResult result = send("POST", "/v1/core-system/oauth/sign-in", body, "application/json", false);
        if (!result.ok()) {
            record("authenticate", false, result.summary());
            return;
        }
        accessToken = jsonField(result.body, "jwtAccessToken");
        refreshToken = jsonField(result.body, "jwtRefreshToken");
        if (blank(accessToken)) {
            record("authenticate", false, "sign-in returned no jwtAccessToken");
            return;
        }
        Step check = validateToken("login");
        record("authenticate", check.pass, check.detail);
    }

    private Step validateToken(String source) {
        HttpResult result = send("GET", "/v1/core-system/application?page=0&size=1", null, null, true);
        if (result.status == 401) {
            return new Step("authenticate", false, source + " token is not accepted (401)");
        }
        if (result.ok() || result.status == 403) {
            String note = result.status == 403
                    ? source + " token accepted; application list is forbidden for this user"
                    : source + " token accepted";
            return new Step("authenticate", true, note);
        }
        return new Step("authenticate", false, result.summary());
    }

    private void resolveLiveReferences() {
        if (blank(config.groupName)) {
            record("resolveLiveReferences", false, "ADS_GROUP_NAME is required");
            return;
        }
        if (blank(config.profileName)) {
            record("resolveLiveReferences", false, "INGESTION_PROFILE_NAME is required");
            return;
        }
        String groupPath = "/v1/core-system/user-management/groups";
        String profilePath = "/v1/core-system/application/system-management/profile/filter?searchText="
                + query(config.profileName) + "&page=0&size=50";
        String policyPath = "/v1/core-system/storage-configuration/storage-policy/all?page=0&size=100";
        if (config.dryRun) {
            send("GET", groupPath, null, null, true);
            send("GET", profilePath, null, null, true);
            send("GET", policyPath, null, null, true);
            resolvedGroupId = "dry-run-group";
            resolvedProfileId = "dry-run-profile";
            resolvedPolicyId = "dry-run-policy";
            resolvedPolicyName = "dry-run-policy";
            resolvedStorageType = "dry-run";
            record("resolveLiveReferences", true,
                    "dry-run group " + config.groupName + " profile " + config.profileName);
            return;
        }
        HttpResult groups = send("GET", groupPath, null, null, true);
        if (!groups.ok()) {
            record("resolveLiveReferences", false, "group list " + groups.summary());
            return;
        }
        resolvedGroupId = groupIdFrom(groups.body, config.groupName);
        if (blank(resolvedGroupId)) {
            String filterBody = "{\"search\":\"" + esc(config.groupName) + "\"}";
            String filterPath = "/v1/core-system/user-management/group/filter?request="
                    + query(filterBody) + "&page=0&size=20";
            HttpResult filtered = send("POST", filterPath, "", "application/json", true);
            if (filtered.ok()) {
                resolvedGroupId = groupIdFrom(filtered.body, config.groupName);
            }
        }
        if (blank(resolvedGroupId)) {
            record("resolveLiveReferences", false,
                    "ADS_USER_GROUP has no name " + config.groupName);
            return;
        }
        HttpResult profiles = send("GET", profilePath, null, null, true);
        if (!profiles.ok()) {
            record("resolveLiveReferences", false, "profile filter " + profiles.summary());
            return;
        }
        String[] profile = profileFrom(profiles.body, config.profileName);
        if (profile == null) {
            record("resolveLiveReferences", false,
                    "ADS_PROFILE has no name " + config.profileName);
            return;
        }
        resolvedProfileId = profile[0];
        resolvedStorageType = profile[1];
        HttpResult policies = send("GET", policyPath, null, null, true);
        if (!policies.ok()) {
            record("resolveLiveReferences", false, "storage policy list " + policies.summary());
            return;
        }
        String[] policy = policyFrom(policies.body, resolvedStorageType);
        if (policy == null) {
            record("resolveLiveReferences", false,
                    "no storage policy for profile storage type " + resolvedStorageType);
            return;
        }
        resolvedPolicyName = policy[0];
        resolvedPolicyId = policy[1];
        String policyNote = blank(resolvedPolicyId) ? resolvedPolicyName : resolvedPolicyName + " id=" + resolvedPolicyId;
        record("resolveLiveReferences", true,
                "group " + resolvedGroupId
                        + " profile " + resolvedProfileId
                        + " storage " + resolvedStorageType
                        + " policy " + policyNote);
    }

    private static String groupIdFrom(String body, String wanted) {
        String byReference = null;
        for (String object : objectsWithField(body, "groupName")) {
            String id = jsonField(object, "groupId");
            if (blank(id)) {
                continue;
            }
            if (wanted.equals(jsonField(object, "groupName"))) {
                return id;
            }
            if (byReference == null && wanted.equals(jsonField(object, "referenceName"))) {
                byReference = id;
            }
        }
        return byReference;
    }

    private static String[] profileFrom(String body, String wanted) {
        for (String object : objectsWithField(body, "name")) {
            if (!wanted.equals(jsonField(object, "name"))) {
                continue;
            }
            String id = jsonField(object, "id");
            String storageType = jsonField(object, "storageType");
            if (notBlank(id) && notBlank(storageType)) {
                return new String[] {id, storageType};
            }
        }
        return null;
    }

    private static String[] policyFrom(String body, String storageType) {
        String fallbackName = null;
        String fallbackId = null;
        boolean defaultStorage = "DEFAULT_STORAGE".equals(storageType);
        for (String object : objectsWithField(body, "policyName")) {
            String type = jsonField(object, "storageType");
            if (!defaultStorage && !storageType.equals(type)) {
                continue;
            }
            String name = jsonField(object, "policyName");
            if (blank(name)) {
                continue;
            }
            String id = policyIdFrom(object);
            if (defaultTier(object)) {
                return new String[] {name, id};
            }
            if (!defaultStorage && fallbackName == null) {
                fallbackName = name;
                fallbackId = id;
            }
        }
        if (fallbackName == null) {
            return null;
        }
        return new String[] {fallbackName, fallbackId};
    }

    private static boolean defaultTier(String object) {
        return Pattern.compile("\"defaultTier\"\\s*:\\s*true").matcher(object).find();
    }

    private static String policyIdFrom(String object) {
        Matcher matcher = Pattern.compile(
                "storage-policy/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})")
                .matcher(object);
        if (matcher.find()) {
            return matcher.group(1);
        }
        return null;
    }

    private static List<String> objectsWithField(String body, String field) {
        List<String> objects = new ArrayList<String>();
        if (body == null) {
            return objects;
        }
        Matcher matcher = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:").matcher(body);
        while (matcher.find()) {
            String object = enclosingObject(body, matcher.start());
            if (object != null && !objects.contains(object)) {
                objects.add(object);
            }
        }
        return objects;
    }

    private static String enclosingObject(String body, int index) {
        int depth = 0;
        int start = -1;
        for (int i = index; i >= 0; i--) {
            char c = body.charAt(i);
            if (c == '}') {
                depth++;
            } else if (c == '{') {
                if (depth == 0) {
                    start = i;
                    break;
                }
                depth--;
            }
        }
        if (start < 0) {
            return null;
        }
        depth = 0;
        for (int i = start; i < body.length(); i++) {
            char c = body.charAt(i);
            if (c == '{') {
                depth++;
            } else if (c == '}') {
                depth--;
                if (depth == 0) {
                    return body.substring(start, i + 1);
                }
            }
        }
        return null;
    }

    private boolean createNamed(String step, String namePrefix) {
        applicationName = sanityApplicationName();
        String description = "Dev Sanity Test " + LocalDate.now(ZoneOffset.UTC);
        StringBuilder request = new StringBuilder();
        request.append("{");
        request.append("\"sourceName\":\"").append(esc(applicationName)).append("\",");
        request.append("\"description\":\"").append(esc(description)).append("\",");
        request.append("\"notes\":\"BE sanity\",");
        request.append("\"applicationStatus\":\"DRAFT\",");
        request.append("\"applicationType\":\"ACTIVE_ARCHIVING\",");
        request.append("\"applicationCategory\":[\"").append(esc(config.category)).append("\"],");
        request.append("\"accessMode\":\"DEV\",");
        if (notBlank(resolvedPolicyId)) {
            request.append("\"policyId\":\"").append(esc(resolvedPolicyId)).append("\",");
        }
        request.append("\"policyName\":\"").append(esc(resolvedPolicyName)).append("\",");
        request.append("\"groupIds\":[\"").append(esc(resolvedGroupId)).append("\"]");
        if (notBlank(config.retentionPolicyId)) {
            request.append(",\"retentionSetRequestBeanList\":[{");
            request.append("\"retentionPolicyId\":\"").append(esc(config.retentionPolicyId)).append("\",");
            request.append("\"policyName\":\"").append(esc(resolvedPolicyName)).append("\"");
            request.append("}]");
        }
        request.append("}");
        HttpResult result = multipart(
                "POST",
                "/v1/core-system/application",
                form().text("request", request.toString()));
        if (!result.ok()) {
            record(step, false, result.summary());
            return false;
        }
        applicationId = jsonField(result.body, "id");
        String status = jsonField(result.body, "applicationStatus");
        String returnedName = jsonField(result.body, "sourceName");
        if (notBlank(returnedName) && !"dry-run".equals(returnedName)) {
            applicationName = returnedName;
        }
        boolean draft = blank(status) || "DRAFT".equalsIgnoreCase(status) || "Draft".equalsIgnoreCase(status);
        if (blank(applicationId)) {
            record(step, false, "response has no application id");
            return false;
        }
        createdApplicationIds.add(applicationId);
        record(step, draft,
                applicationName + " id=" + applicationId + " status=" + (blank(status) ? "unspecified" : status));
        return notBlank(applicationId);
    }

    private String uploadMetadata(String step, Path file) {
        if (file == null || !Files.isRegularFile(file)) {
            record(step, false, "metadata file is missing: " + file);
            return null;
        }
        String jobName = "Meta_" + System.currentTimeMillis();
        String contentType = file.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".zip")
                ? "application/zip"
                : "application/json";
        HttpResult result = multipart(
                "POST",
                "/v1/core-system/application/metadata",
                form()
                        .file("file", file, contentType)
                        .text("applicationId", applicationId)
                        .text("jobName", jobName));
        if (!result.ok()) {
            record(step, false, file.getFileName() + " " + result.summary());
            return null;
        }
        String jobId = firstPresent(result.body, "backgroundJobId", "id");
        record(step, true, file.getFileName() + " job=" + show(jobId));
        return blank(jobId) ? "" : jobId;
    }

    private boolean waitForBackgroundJob(String step, String jobId) {
        if (config.dryRun) {
            send("GET", "/v1/core-system/system-management/background-job/" + jobId, null, null, true);
            record(step, true, "dry-run, metadata completion check not waited");
            return true;
        }
        if (blank(jobId)) {
            record(step, false, "metadata upload did not return a background job id");
            return false;
        }
        long deadline = System.currentTimeMillis() + config.importTimeoutSeconds * 1000L;
        String last = "accepted";
        while (System.currentTimeMillis() < deadline) {
            HttpResult result = send(
                    "GET",
                    "/v1/core-system/system-management/background-job/" + jobId,
                    null,
                    null,
                    true);
            if (result.status == 401 || result.status == 403) {
                record(step, false, result.summary());
                return false;
            }
            if (result.ok()) {
                String status = statusName(result.body);
                if (notBlank(status)) {
                    last = status;
                    log(step + " " + status);
                    if ("COMPLETED".equals(status)) {
                        record(step, true, jobId + " COMPLETED");
                        return true;
                    }
                    if (failedImportStatus(status)) {
                        record(step, false, jobId + " " + status);
                        return false;
                    }
                }
            }
            sleepQuietly(config.importPollSeconds);
        }
        record(step, false, jobId + " still " + last + " after " + config.importTimeoutSeconds + "s");
        return false;
    }

    private void ingestData(String step, String level, String targetApplication) {
        String schema = "application".equals(level) ? "" : dataSchema;
        String table = "table".equals(level) ? dataTable : "";
        if ("table".equals(level) && blank(dataTable)) {
            record(step, false, "Table name is required for table level");
            return;
        }
        if (("table".equals(level) || "schema".equals(level)) && blank(dataSchema)) {
            record(step, false, "Schema name is required for " + level + " level");
            return;
        }
        if (("table".equals(level) || "schema".equals(level)) && blank(dataSource)) {
            record(step, false, "Source path is required for " + level + " level");
            return;
        }
        if (blank(resolvedProfileId)) {
            record(step, false, "profile id was not resolved from INGESTION_PROFILE_NAME");
            return;
        }
        String jobName = "Job_name_" + System.currentTimeMillis();
        String preBody = sourceInput(level, schema, table, dataSource, targetApplication, jobName, false);
        log("input " + preBody);
        HttpResult pre = send(
                "POST",
                "/v1/ingestion-system/ingestion/pre-validation",
                preBody,
                "application/json",
                true);
        String preAnswer = pre.body == null ? "" : pre.body.trim();
        if (!config.dryRun && (!pre.ok() || "false".equalsIgnoreCase(preAnswer))) {
            record(step, false, "pre-validation " + pre.summary());
            return;
        }
        String inputJson = sourceInput(level, schema, table, dataSource, targetApplication, jobName, true);
        triggerIngestion(step, jobName, inputJson, null, null);
    }

    private void ingestFile(String label, String mode, String level, String schema, String table, Path upload) {
        String step = "ingest_" + label;
        if ("table".equals(level) && blank(table)) {
            record(step, false, "table name was not found for " + upload);
            return;
        }
        if (upload == null || !Files.isRegularFile(upload)) {
            record(step, false, "upload file is missing: " + upload);
            return;
        }
        String jobName = "Job_name_" + System.currentTimeMillis();
        String inputJson = fileInputJson(level, mode, schema, table, applicationName, applicationId, jobName);
        log("input " + inputJson);
        String contentType = upload.getFileName().toString().toLowerCase(Locale.ROOT).endsWith(".csv")
                ? "text/csv"
                : "application/zip";
        triggerIngestion(step, jobName, inputJson, upload, contentType);
    }

    private void triggerIngestion(String step, String jobName, String inputJson, Path upload, String contentType) {
        String trigger = "{"
                + "\"input\":\"" + Base64.getEncoder().encodeToString(inputJson.getBytes(StandardCharsets.UTF_8)) + "\","
                + "\"jobType\":\"Ingestion\","
                + "\"isStreaming\":false"
                + "}";
        Form form = form()
                .text("performanceReportEnabled", "true")
                .text("request", trigger)
                .text("jobName", jobName);
        if (upload != null) {
            form.file("file", upload, contentType);
        }
        HttpResult result = multipart(
                "POST",
                "/v1/job-service/system-management/job/trigger?jobName=" + url(jobName),
                form);
        if (!result.ok()) {
            record(step, false, result.summary());
            return;
        }
        if (!config.pollJob) {
            record(step, true, jobName + " accepted");
            return;
        }
        if (config.dryRun) {
            record(step, true, jobName + " dry-run");
            return;
        }
        String jobId = firstPresent(result.body, "id", "masterJobId", "processId");
        pollJob(step, jobName, jobId);
    }

    private void pollJob(String step, String jobName, String jobId) {
        long deadline = System.currentTimeMillis() + config.jobTimeoutSeconds * 1000L;
        String last = "accepted";
        while (System.currentTimeMillis() < deadline) {
            HttpResult result;
            if (notBlank(jobId)) {
                result = send("GET", "/v1/job-service/status-monitoring/" + jobId, null, null, true);
            } else {
                String body = "{\"jobName\":\"" + esc(jobName) + "\"}";
                result = send(
                        "POST",
                        "/v1/job-service/status-monitoring/filter?page=0&size=5",
                        body,
                        "application/json",
                        true);
            }
            if (result.ok()) {
                String status = jsonField(result.body, "jobStatus");
                if (notBlank(status)) {
                    last = status;
                    if ("COMPLETED".equals(status)) {
                        record(step, true, jobName + " COMPLETED");
                        return;
                    }
                    if (isTerminalFailure(status)) {
                        record(step, false, jobName + " " + status);
                        return;
                    }
                }
            }
            sleepQuietly(config.pollSeconds);
        }
        record(step, false, jobName + " still " + last + " after " + config.jobTimeoutSeconds + "s");
    }

    private void importApplication() {
        Path zip = config.importZip;
        if (zip == null || !Files.isRegularFile(zip)) {
            record("importApplication", false, "IMPORT_ZIP_PATH is missing");
            return;
        }
        if (blank(config.groupName)) {
            record("importApplication", false, "ADS_GROUP_NAME is required (JSON array of group names)");
            return;
        }
        String name = sanityApplicationName();
        importedApplicationName = name;
        String jobName = fitName("ImpJob" + stamp());
        importJobName = jobName;
        String groupJson = config.groupName.trim().startsWith("[")
                ? config.groupName.trim()
                : "[\"" + esc(config.groupName.trim()) + "\"]";
        HttpResult result = multipart(
                "POST",
                "/v1/core-system/application/import",
                form()
                        .file("file", zip, "application/zip")
                        .text("applicationName", name)
                        .text("groupName", groupJson)
                        .text("jobName", jobName));
        record("importApplication", result.ok(), result.ok() ? name + " accepted" : result.summary());
    }

    private void waitForImport() {
        String userFilter = "{\"name\":\"" + esc(config.username) + "\",\"status\":\"\",\"groupName\":\"\",\"alert\":false}";
        String jobFilter = "{\"searchText\":\"" + esc(importJobName)
                + "\",\"status\":\"\",\"type\":\"APPLICATION_IMPORT\",\"applicationName\":\"\",\"userName\":\"\"}";
        if (config.dryRun) {
            send("POST", "/v1/core-system/user-management/users/filter?page=0&size=20", userFilter, "application/json", true);
            send("POST", "/v1/core-system/system-management/background-job/dry-run-user?page=0&size=20",
                    jobFilter, "application/json", true);
            send("GET", "/v1/core-system/system-management/background-job/sub-job-all/dry-run-job", null, null, true);
            record("waitForImport", true, "dry-run, import completion check not waited");
            return;
        }
        if (blank(config.username)) {
            record("waitForImport", false, "ADS_USERNAME is required to watch the import job");
            return;
        }
        HttpResult users = send(
                "POST",
                "/v1/core-system/user-management/users/filter?page=0&size=20",
                userFilter,
                "application/json",
                true);
        if (!users.ok()) {
            record("waitForImport", false, "user lookup " + users.summary());
            return;
        }
        String userId = userIdFrom(users.body, config.username);
        if (blank(userId)) {
            record("waitForImport", false, "no user id for " + config.username);
            return;
        }
        long deadline = System.currentTimeMillis() + config.importTimeoutSeconds * 1000L;
        String last = "not listed";
        while (System.currentTimeMillis() < deadline) {
            HttpResult listed = send(
                    "POST",
                    "/v1/core-system/system-management/background-job/" + userId + "?page=0&size=20",
                    jobFilter,
                    "application/json",
                    true);
            if (listed.status == 401 || listed.status == 403) {
                record("waitForImport", false, "import job list " + listed.summary());
                return;
            }
            String job = jobObject(listed.body, importJobName);
            if (job == null) {
                last = "import job not listed";
                log(last);
            } else {
                String jobId = jsonField(job, "id");
                String parent = statusName(job);
                String metadata = null;
                String search = null;
                String creation = null;
                if (notBlank(jobId)) {
                    HttpResult subs = send(
                            "GET",
                            "/v1/core-system/system-management/background-job/sub-job-all/" + jobId,
                            null,
                            null,
                            true);
                    if (subs.ok()) {
                        metadata = subStatus(subs.body, "INGEST_METADATA");
                        search = subStatus(subs.body, "INGEST_SEARCH");
                        creation = subStatus(subs.body, "APPLICATION_CREATION");
                    }
                }
                last = "import=" + show(parent)
                        + " application=" + show(creation)
                        + " metadata=" + show(metadata)
                        + " search=" + show(search);
                log(importJobName + " " + last);
                if (failedImportStatus(parent) || failedImportStatus(metadata)
                        || failedImportStatus(search) || failedImportStatus(creation)) {
                    record("waitForImport", false, last);
                    return;
                }
                boolean metadataDone = "COMPLETED".equals(metadata) || (metadata == null && "COMPLETED".equals(parent));
                boolean searchDone = search == null || "COMPLETED".equals(search);
                boolean creationDone = creation == null || "COMPLETED".equals(creation);
                if ("COMPLETED".equals(parent) && metadataDone && searchDone && creationDone) {
                    record("waitForImport", true, last);
                    return;
                }
            }
            sleepQuietly(config.importPollSeconds);
        }
        record("waitForImport", false, last + " after " + config.importTimeoutSeconds + "s");
    }

    private static String userIdFrom(String body, String username) {
        for (String object : objectsWithField(body, "name")) {
            if (username.equalsIgnoreCase(jsonField(object, "name"))) {
                String id = jsonField(object, "id");
                if (notBlank(id) && id.indexOf('-') > 0) {
                    return id;
                }
            }
        }
        return null;
    }

    private static String jobObject(String body, String jobName) {
        for (String object : objectsWithField(body, "name")) {
            if (jobName.equals(jsonField(object, "name"))) {
                String id = jsonField(object, "id");
                if (notBlank(id) && id.indexOf('-') > 0) {
                    return object;
                }
            }
        }
        return null;
    }

    private static String subStatus(String body, String type) {
        for (String object : objectsWithField(body, "type")) {
            if (type.equals(jsonField(object, "type"))) {
                return statusName(object);
            }
        }
        return null;
    }

    private static String statusName(String object) {
        if (object == null) {
            return null;
        }
        Matcher matcher = Pattern.compile("\"status\"\\s*:\\s*\\{[^}]*\"name\"\\s*:\\s*\"([^\"]*)\"")
                .matcher(object);
        if (matcher.find()) {
            return matcher.group(1);
        }
        return jsonField(object, "status");
    }

    private static boolean failedImportStatus(String status) {
        return "ERROR".equals(status)
                || "CANCELLED".equals(status)
                || "STOPPED".equals(status)
                || "PARTIALLY_COMPLETED".equals(status);
    }

    private void runSearches() {
        if (config.skipImport && blank(importedApplicationName)) {
            record("find_imported_application", false, "import was skipped, so the imported application id is not available");
            record("list_searches", false, "imported application id is not available");
            return;
        }
        if (failed("importApplication") || failed("waitForImport")) {
            record("find_imported_application", false, "import did not complete");
            record("list_searches", false, "import did not complete");
            return;
        }
        if (blank(importedApplicationName)) {
            importApplication();
            if (failed("importApplication")) {
                record("find_imported_application", false, "import did not complete");
                record("list_searches", false, "import did not complete");
                return;
            }
            waitForImport();
            if (failed("waitForImport")) {
                record("find_imported_application", false, "import did not complete");
                record("list_searches", false, "import did not complete");
                return;
            }
        }
        String appId = findImportedApplicationId();
        if (blank(appId)) {
            record("list_searches", false, "imported application id is not available");
            return;
        }
        List<SavedSearch> searches = listSearches(appId);
        if (searches == null) {
            return;
        }
        int index = 1;
        for (SavedSearch search : searches) {
            String label = String.format(Locale.ROOT, "%02d", index);
            executeNormalSearch(label, search);
            executeBackgroundSearch(label, search, appId);
            index++;
        }
    }

    private String findImportedApplicationId() {
        String path = "/v1/core-system/application/id/by-name?applicationName=" + query(importedApplicationName);
        HttpResult result = send("GET", path, null, null, true);
        if (config.dryRun) {
            importedApplicationId = "dry-run";
            record("find_imported_application", true, importedApplicationName + " id=dry-run");
            return importedApplicationId;
        }
        if (!result.ok()) {
            record("find_imported_application", false, result.summary());
            return null;
        }
        String id = firstPresent(result.body, "applicationId", "id");
        if (blank(id) || id.indexOf('-') < 0) {
            record("find_imported_application", false, "no application id for " + importedApplicationName);
            return null;
        }
        importedApplicationId = id;
        record("find_imported_application", true, importedApplicationName + " id=" + id);
        return id;
    }

    private List<SavedSearch> listSearches(String appId) {
        if (config.dryRun) {
            send("GET", searchListPath(appId, 0), null, null, true);
            log("DRY normal  POST /v1/search-service/application/search/query/{searchId}/ADVANCE_SEARCH/execute?page=1&size=10");
            log("DRY background  POST /v1/search-service/application/background-search/save");
            log("DRY background  GET /v1/search-service/application/background-search/view-search-result/{backgroundJobId}");
            log("DRY background  POST /v1/search-service/application/background-search/{backgroundJobId}?page=1&size=10");
            record("list_searches", true, "dry-run, saved searches are listed on a live run");
            return new ArrayList<SavedSearch>();
        }
        List<SavedSearch> found = new ArrayList<SavedSearch>();
        int page = 0;
        int totalPages = 1;
        while (page < totalPages && page < 100) {
            HttpResult result = send("GET", searchListPath(appId, page), null, null, true);
            if (!result.ok()) {
                record("list_searches", false, result.summary());
                return null;
            }
            totalPages = Math.max(1, jsonInt(result.body, "totalPages", 1));
            for (String object : objectsWithField(result.body, "searchName")) {
                String id = jsonField(object, "id");
                String name = jsonField(object, "searchName");
                String type = jsonField(object, "searchType");
                if (blank(type)) {
                    type = "ADVANCE_SEARCH";
                }
                if (blank(id) || id.indexOf('-') < 0 || alreadyListed(found, id)) {
                    continue;
                }
                found.add(new SavedSearch(id, blank(name) ? id : name, type));
            }
            page++;
        }
        if (found.isEmpty()) {
            record("list_searches", false, "no saved searches on " + importedApplicationName);
            return null;
        }
        record("list_searches", true, found.size() + " searches on " + importedApplicationName);
        return found;
    }

    private static boolean alreadyListed(List<SavedSearch> found, String id) {
        for (SavedSearch search : found) {
            if (id.equals(search.id)) {
                return true;
            }
        }
        return false;
    }

    private static String searchListPath(String appId, int page) {
        return "/v1/search-service/application/advance-search/" + appId
                + "/filter?searchName=&searchStatus=&categoryId=&page=" + page
                + "&size=50&sort=name,asc&parentSearchId=";
    }

    private void executeNormalSearch(String label, SavedSearch search) {
        String step = "search_" + label + "_normal";
        String path = "/v1/search-service/application/search/query/" + search.id + "/"
                + query(search.type) + "/execute?page=1&size=10";
        int previous = callTimeoutSeconds;
        callTimeoutSeconds = Math.max(config.timeoutSeconds, config.searchTimeoutSeconds);
        HttpResult result;
        try {
            result = multipart("POST", path, form().text("request", "{\"payload\":{\"C_ADDRESS\":\"\"}}"));
        } finally {
            callTimeoutSeconds = previous;
        }
        if (config.dryRun) {
            record(step, true, search.name + " dry-run");
            return;
        }
        if (!result.ok() || result.body.indexOf("\"result\"") < 0) {
            record(step, false, search.name + " " + result.summary());
            return;
        }
        record(step, true, search.name + " " + resultDetail(result.body));
    }

    private void executeBackgroundSearch(String label, SavedSearch search, String appId) {
        String step = "search_" + label + "_background";
        String jobName = "Job_name_" + System.currentTimeMillis();
        String uiInfo = "{\"payload\":{\"C_ADDRESS\":\"\"},\"pageUrl\":\"searches/execute/result/"
                + appId + "/" + search.id + "/" + UUID.randomUUID() + "\"}";
        String request = "{\"name\":\"" + esc(jobName) + "\",\"searchId\":\"" + esc(search.id)
                + "\",\"payload\":{\"C_ADDRESS\":\"\"},\"backgroundJobType\":\"BACKGROUND_SEARCH\",\"uiInfo\":\""
                + esc(uiInfo) + "\"}";
        HttpResult saved = multipart(
                "POST",
                "/v1/search-service/application/background-search/save",
                form().text("bgSearch", request));
        if (config.dryRun) {
            send("GET", "/v1/core-system/system-management/background-job/{backgroundJobId}", null, null, true);
            send("GET", "/v1/search-service/application/background-search/view-search-result/{backgroundJobId}", null, null, true);
            send("POST", "/v1/search-service/application/background-search/{backgroundJobId}?page=1&size=10",
                    "{}", "application/json", true);
            record(step, true, search.name + " dry-run");
            return;
        }
        if (!saved.ok()) {
            record(step, false, search.name + " " + saved.summary());
            return;
        }
        String jobId = firstPresent(saved.body, "backgroundJobId", "id");
        if (blank(jobId)) {
            record(step, false, search.name + " background search did not return a job id");
            return;
        }
        String waited = watchBackgroundJob(jobId, config.searchBackgroundTimeoutSeconds);
        if (waited != null) {
            record(step, false, search.name + " " + waited);
            return;
        }
        HttpResult view = send(
                "GET",
                "/v1/search-service/application/background-search/view-search-result/" + jobId,
                null,
                null,
                true);
        if (!view.ok()) {
            record(step, false, search.name + " view-search-result " + view.summary());
            return;
        }
        String resultPath = backgroundResultPath(view.body, jobId);
        HttpResult rows = send("POST", resultPath, "{}", "application/json", true);
        if (!rows.ok() || rows.body.indexOf("\"result\"") < 0) {
            record(step, false, search.name + " " + rows.summary());
            return;
        }
        record(step, true, search.name + " " + jobName + " " + resultDetail(rows.body));
    }

    private String watchBackgroundJob(String jobId, int timeoutSeconds) {
        long deadline = System.currentTimeMillis() + timeoutSeconds * 1000L;
        String last = "accepted";
        while (System.currentTimeMillis() < deadline) {
            HttpResult result = send(
                    "GET",
                    "/v1/core-system/system-management/background-job/" + jobId,
                    null,
                    null,
                    true);
            if (result.status == 401 || result.status == 403) {
                return result.summary();
            }
            if (result.ok()) {
                String status = statusName(result.body);
                if (notBlank(status)) {
                    last = status;
                    log(jobId + " " + status);
                    if ("COMPLETED".equals(status)) {
                        return null;
                    }
                    if (failedImportStatus(status)) {
                        return jobId + " " + status;
                    }
                }
            }
            sleepQuietly(config.pollSeconds);
        }
        return jobId + " still " + last + " after " + timeoutSeconds + "s";
    }

    private String backgroundResultPath(String body, String jobId) {
        Matcher matcher = Pattern.compile("\"searchResultURL\"\\s*:\\s*\\{\\s*\"href\"\\s*:\\s*\"([^\"]+)\"")
                .matcher(body == null ? "" : body);
        if (matcher.find()) {
            String href = matcher.group(1);
            int api = href.indexOf("/v1/");
            if (api >= 0) {
                return href.substring(api);
            }
        }
        return "/v1/search-service/application/background-search/" + jobId + "?page=1&size=10";
    }

    private static String resultDetail(String body) {
        int rows = 0;
        int from = 0;
        String token = "\"RESULT_ROW_ID\"";
        while (body != null && from < body.length()) {
            int found = body.indexOf(token, from);
            if (found < 0) {
                break;
            }
            rows++;
            from = found + token.length();
        }
        if (rows == 0 && body != null && body.contains("\"result\":[") && !body.contains("\"result\":[]")) {
            return "rows returned, queryId=" + show(jsonField(body, "queryId"));
        }
        return rows + " rows, queryId=" + show(jsonField(body, "queryId"));
    }

    private static int jsonInt(String body, String field, int fallback) {
        if (body == null) {
            return fallback;
        }
        Matcher matcher = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(\\d+)").matcher(body);
        if (matcher.find()) {
            try {
                return Integer.parseInt(matcher.group(1));
            } catch (NumberFormatException ex) {
                return fallback;
            }
        }
        return fallback;
    }

    private static final class SavedSearch {
        private final String id;
        private final String name;
        private final String type;

        private SavedSearch(String id, String name, String type) {
            this.id = id;
            this.name = name;
            this.type = type;
        }
    }

    private void cleanup() {
        if (createdApplicationIds.isEmpty()) {
            record("cleanup", false, "no application id to delete");
            return;
        }
        boolean ok = true;
        StringBuilder detail = new StringBuilder();
        for (String id : createdApplicationIds) {
            String jobName = fitName("Del" + stamp());
            HttpResult result = send(
                    "DELETE",
                    "/v1/core-system/application/" + id + "?jobName=" + url(jobName),
                    null,
                    null,
                    true);
            if (detail.length() > 0) {
                detail.append("; ");
            }
            detail.append(id).append(result.ok() ? " deleted" : " " + result.summary());
            ok = ok && result.ok();
        }
        record("cleanup", ok, detail.toString());
    }

    private String sourceInput(
            String level, String schema, String table, String source, String application, String jobName, boolean skipValidation) {
        StringBuilder json = new StringBuilder();
        json.append("{");
        json.append("\"application\":\"").append(esc(application)).append("\",");
        json.append("\"schema\":\"").append(esc(schema)).append("\",");
        json.append("\"table\":\"").append(esc(table)).append("\",");
        json.append("\"source\":\"").append(esc(source)).append("\",");
        json.append("\"ingestionMode\":\"INGEST_SOURCE\",");
        json.append("\"profileId\":\"").append(esc(resolvedProfileId)).append("\",");
        json.append("\"filesCountPerSet\":").append(config.filesCountPerSet).append(",");
        json.append("\"validateSource\":").append(config.validateSource).append(",");
        json.append("\"incomingTopic\":\"\",");
        json.append("\"errorTopic\":\"\",");
        json.append("\"additionalInputBean\":{\"isValidated\":false,\"compressionRules\":[]},");
        json.append("\"jobName\":\"").append(esc(jobName)).append("\",");
        json.append("\"performanceReportEnabled\":true");
        if ("table".equals(level)) {
            json.append(",\"isTableLevel\":true");
        }
        if (skipValidation) {
            json.append(",\"skipValidation\":true");
        }
        json.append("}");
        return json.toString();
    }

    private String fileInputJson(
            String level, String mode, String schema, String table, String application, String applicationIdValue, String jobName) {
        boolean tableLevel = "table".equals(level);
        boolean applicationCsv = "INGEST_CSV_DATA".equals(mode) && "application".equals(level);
        StringBuilder json = new StringBuilder();
        json.append("{");
        json.append("\"applicationName\":\"").append(esc(application)).append("\",");
        json.append("\"application\":\"").append(esc(application)).append("\",");
        json.append("\"schema\":\"").append(esc(schema)).append("\",");
        json.append("\"table\":\"").append(esc(table)).append("\",");
        json.append("\"source\":").append(applicationCsv ? "\"\"" : "null").append(",");
        json.append("\"profileId\":null,");
        json.append("\"filesCountPerSet\":").append(config.filesCountPerSet).append(",");
        json.append("\"validateSource\":").append(config.validateSource).append(",");
        json.append("\"incomingTopic\":").append(applicationCsv ? "\"\"" : "null").append(",");
        json.append("\"errorTopic\":").append(applicationCsv ? "\"\"" : "null").append(",");
        json.append("\"additionalInputBean\":{\"isValidated\":false},");
        json.append("\"ingestionMode\":\"").append(esc(mode)).append("\",");
        json.append("\"performanceReportEnabled\":true,");
        json.append("\"applicationId\":\"").append(esc(applicationIdValue)).append("\",");
        json.append("\"jobName\":\"").append(esc(jobName)).append("\"");
        if ("INGEST_CSV_DATA".equals(mode)) {
            json.append(",\"isTableLevel\":").append(tableLevel);
        }
        json.append("}");
        return json.toString();
    }

    private Path metadataFile() {
        if (notBlank(config.metadataUpload)) {
            return Path.of(config.metadataUpload);
        }
        Path tpch = suiteFile("Metadata_Upload", "tpch.json");
        if (Files.isRegularFile(tpch)) {
            return tpch;
        }
        return suiteFile("Metadata_Upload", "2000_Tables.json");
    }

    private static String fileLabel(Path file) {
        String name = file.getFileName().toString();
        int dot = name.lastIndexOf('.');
        return dot > 0 ? name.substring(0, dot) : name;
    }

    private Path suiteFile(String folder, String name) {
        Path beside = Config.scriptDir().getParent().resolve(folder).resolve(name);
        if (Files.isRegularFile(beside)) {
            return beside;
        }
        Path saved = dataFile(folder, name);
        if (Files.isRegularFile(saved)) {
            return saved;
        }
        return beside;
    }

    private static Path dataFile(String folder, String name) {
        return Path.of(System.getProperty("user.home"), "Documents", "Test_suite", folder, name);
    }

    private Path csvMetadata(String level) {
        if ("table".equals(level)) {
            return suiteFile("Table_level_CSV_Ingestion", "SAKILA_metadata.json");
        }
        if ("schema".equals(level)) {
            return suiteFile("Schema_level_CSV_Ingestion", "SAKILA_metadata.json");
        }
        return suiteFile("App_Level_CSV_Ingestion", "SAKILA_metadata.json");
    }

    private Path csvUpload(String level) {
        if ("table".equals(level)) {
            return suiteFile("Table_level_CSV_Ingestion", "SAKILA-ACTOR-1-00000001.csv");
        }
        if ("schema".equals(level)) {
            return suiteFile("Schema_level_CSV_Ingestion", "App_SAKILA.zip");
        }
        return suiteFile("App_Level_CSV_Ingestion", "App_SAKILA.zip");
    }

    private static String schemaName(Path json) {
        if (json == null || !Files.isRegularFile(json)) {
            return "";
        }
        try {
            String head = Files.readString(json, StandardCharsets.UTF_8);
            if (head.length() > 4000) {
                head = head.substring(0, 4000);
            }
            Matcher matcher = Pattern.compile("\"name\"\\s*:\\s*\"([^\"]+)\"").matcher(head);
            if (matcher.find()) {
                return matcher.group(1);
            }
        } catch (IOException ex) {
            return "";
        }
        return "";
    }

    private static String tableFromCsv(Path csv) {
        if (csv == null) {
            return "";
        }
        String name = csv.getFileName().toString();
        int dot = name.lastIndexOf('.');
        if (dot > 0) {
            name = name.substring(0, dot);
        }
        String[] parts = name.split("-");
        return parts.length >= 2 ? parts[1] : "";
    }

    private String ingestionMode(String level) {
        String raw = "application".equals(level) ? config.applicationMode : config.ingestionMode;
        return normalizeMode(raw);
    }

    private static String normalizeMode(String raw) {
        if (blank(raw)) {
            return "INGEST_SOURCE";
        }
        String mode = raw.trim().toUpperCase(Locale.ROOT);
        if ("INGEST_CSV".equals(mode)) {
            return "INGEST_CSV_DATA";
        }
        return mode;
    }

    private Path uploadFor(String mode, String level) {
        if ("INGEST_CSV_DATA".equals(mode)) {
            return config.csvPath;
        }
        if ("INGEST_CONTENT".equals(mode)) {
            return config.importZip;
        }
        return null;
    }

    private static boolean needsFile(String mode) {
        return "INGEST_CSV_DATA".equals(mode) || "INGEST_CONTENT".equals(mode);
    }

    private static boolean isTerminalFailure(String status) {
        return "FAILED".equals(status)
                || "CANCELLED".equals(status)
                || "STOPPED".equals(status)
                || "ROLLBACK_FAILED".equals(status)
                || "REJECTED".equals(status)
                || "PARTIALLY_COMPLETED".equals(status);
    }

    private HttpResult send(String method, String path, String body, String contentType, boolean authorized) {
        String url = config.baseUrl + path;
        if (config.dryRun) {
            log("DRY " + method + " " + url);
            if (body != null && !path.contains("sign-in")) {
                log("DRY body " + clip(body));
            }
            return HttpResult.dry(url);
        }
        return dispatch(method, url, body, contentType, authorized, true);
    }

    private HttpResult dispatch(
            String method, String url, String body, String contentType, boolean authorized, boolean retryAuth) {
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(config.timeoutSeconds));
        if (authorized && notBlank(accessToken)) {
            builder.header("Authorization", "Bearer " + accessToken);
        }
        if ("GET".equals(method)) {
            builder.GET();
        } else if ("DELETE".equals(method)) {
            builder.DELETE();
        } else {
            builder.header("Content-Type", contentType);
            builder.method(method, HttpRequest.BodyPublishers.ofString(body == null ? "" : body));
        }
        HttpResult result = execute(builder.build());
        if (result.status == 401 && retryAuth && authorized && refresh()) {
            return dispatch(method, url, body, contentType, authorized, false);
        }
        return result;
    }

    private HttpResult multipart(String method, String path, Form form) {
        String url = config.baseUrl + path;
        if (config.dryRun) {
            log("DRY " + method + " " + url + " multipart " + form.names());
            return HttpResult.dry(url);
        }
        String boundary = "----AdsSanity" + stamp();
        byte[] payload;
        try {
            payload = form.bytes(boundary);
        } catch (IOException ex) {
            return HttpResult.error(url, ex.getMessage());
        }
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(callTimeoutSeconds))
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
        if (notBlank(accessToken)) {
            builder.header("Authorization", "Bearer " + accessToken);
        }
        HttpResult result = execute(builder.build());
        if (result.status == 401 && refresh()) {
            return multipartOnce(method, path, form);
        }
        return result;
    }

    private HttpResult multipartOnce(String method, String path, Form form) {
        String url = config.baseUrl + path;
        String boundary = "----AdsSanity" + stamp();
        byte[] payload;
        try {
            payload = form.bytes(boundary);
        } catch (IOException ex) {
            return HttpResult.error(url, ex.getMessage());
        }
        HttpRequest.Builder builder = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(callTimeoutSeconds))
                .header("Content-Type", "multipart/form-data; boundary=" + boundary)
                .method(method, HttpRequest.BodyPublishers.ofByteArray(payload));
        if (notBlank(accessToken)) {
            builder.header("Authorization", "Bearer " + accessToken);
        }
        return execute(builder.build());
    }

    private HttpResult execute(HttpRequest request) {
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                HttpResponse<String> response = http.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
                HttpResult result = new HttpResult(response.statusCode(), response.body(), request.uri().toString(), null);
                if (retryable(result.status) && attempt < 3) {
                    sleepQuietly(attempt);
                    continue;
                }
                log(result.status + " " + request.method() + " " + request.uri().getPath());
                return result;
            } catch (IOException ex) {
                if (attempt < 3) {
                    sleepQuietly(attempt);
                    continue;
                }
                return HttpResult.error(request.uri().toString(), ex.getMessage());
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                return HttpResult.error(request.uri().toString(), "interrupted");
            }
        }
    }

    private boolean refresh() {
        if (blank(refreshToken)) {
            return loginAgain();
        }
        String body = "{\"refreshToken\":\"" + esc(refreshToken) + "\"}";
        HttpResult result = send("POST", "/v1/core-system/oauth/refresh-token", body, "application/json", false);
        if (!result.ok()) {
            return loginAgain();
        }
        String next = jsonField(result.body, "jwtAccessToken");
        if (blank(next)) {
            return loginAgain();
        }
        accessToken = next;
        String rotated = jsonField(result.body, "jwtRefreshToken");
        if (notBlank(rotated)) {
            refreshToken = rotated;
        }
        return true;
    }

    private boolean loginAgain() {
        if (blank(config.username) || blank(config.password)) {
            return false;
        }
        String body = signInBody();
        HttpResult result = send("POST", "/v1/core-system/oauth/sign-in", body, "application/json", false);
        if (!result.ok()) {
            return false;
        }
        String next = jsonField(result.body, "jwtAccessToken");
        if (blank(next)) {
            return false;
        }
        accessToken = next;
        String rotated = jsonField(result.body, "jwtRefreshToken");
        if (notBlank(rotated)) {
            refreshToken = rotated;
        }
        return true;
    }

    private void record(String name, boolean pass, String detail) {
        steps.add(new Step(name, pass, detail));
        String mark = pass ? "PASS" : "FAIL";
        System.out.println(mark + "  " + name + "  " + detail);
    }

    private boolean failed(String name) {
        for (Step step : steps) {
            if (step.name.equals(name) && !step.pass) {
                return true;
            }
        }
        return false;
    }

    private boolean failedAny() {
        for (Step step : steps) {
            if (!step.pass) {
                return true;
            }
        }
        return false;
    }

    private void printSummary() {
        System.out.println();
        System.out.println(pad("STEP", 24) + pad("RESULT", 8) + "DETAIL");
        System.out.println("----------------------------------------------------------------");
        int passed = 0;
        int failed = 0;
        int skipped = 0;
        for (Step step : steps) {
            String status = statusOf(step);
            System.out.println(pad(step.name, 24) + pad(status, 8) + step.detail);
            if ("FAIL".equals(status)) {
                failed++;
            } else if ("SKIPPED".equals(status)) {
                skipped++;
            } else {
                passed++;
            }
        }
        System.out.println("----------------------------------------------------------------");
        System.out.println(passed + " passed, " + failed + " failed, " + skipped + " skipped, host " + config.baseUrl);
        Path report = writeReport();
        if (report != null) {
            System.out.println("Report " + report.toAbsolutePath());
        }
    }

    private Path writeReport() {
        Instant finished = Instant.now();
        int passed = 0;
        int failed = 0;
        int skipped = 0;
        for (Step step : steps) {
            String status = statusOf(step);
            if ("FAIL".equals(status)) {
                failed++;
            } else if ("SKIPPED".equals(status)) {
                skipped++;
            } else {
                passed++;
            }
        }
        StringBuilder report = new StringBuilder();
        report.append("ADS BE sanity report\n");
        report.append("Started:  ").append(REPORT_TIME.format(startedAt)).append(" UTC\n");
        report.append("Finished: ").append(REPORT_TIME.format(finished)).append(" UTC\n");
        report.append("Host:     ").append(config.baseUrl).append("\n");
        report.append("Mode:     ").append(config.dryRun ? "dry-run" : "live").append("\n");
        report.append("Result:   ").append(failed == 0 ? "PASSED" : "FAILED").append("\n");
        report.append("Counts:   ").append(passed).append(" passed, ")
                .append(failed).append(" failed, ")
                .append(skipped).append(" skipped\n");
        report.append("\nInputs\n");
        report.append("-------\n");
        inputLine(report, "ADS_BASE_URL", config.baseUrl);
        inputLine(report, "ADS_INGESTION_CHOICE", runChoice);
        inputLine(report, "data schema", show(dataSchema));
        inputLine(report, "data table", show(dataTable));
        inputLine(report, "data source", show(dataSource));
        inputLine(report, "ADS_GROUP_NAME", config.groupName);
        inputLine(report, "INGESTION_PROFILE_NAME", config.profileName);
        inputLine(report, "ADS_USERNAME", show(config.username));
        inputLine(report, "ADS_PASSWORD", secret(config.password));
        inputLine(report, "ADS_AUTH_TOKEN", secret(config.authToken));
        inputLine(report, "METADATA_JSON_PATH", fileInput(config.metadataJson));
        inputLine(report, "IMPORT_ZIP_PATH", fileInput(config.importZip));
        inputLine(report, "ADS_CSV_PATH", fileInput(config.csvPath));
        inputLine(report, "APPLICATION_CATEGORY", config.category);
        inputLine(report, "FILES_COUNT_PER_SET", Integer.toString(config.filesCountPerSet));
        inputLine(report, "VALIDATE_SOURCE", Boolean.toString(config.validateSource));
        inputLine(report, "ADS_SCHEMA", show(config.schema));
        inputLine(report, "ADS_TABLE", show(config.table));
        inputLine(report, "ADS_SOURCE_PATH", show(config.sourcePath));
        inputLine(report, "ADS_INGESTION_MODE", config.ingestionMode);
        inputLine(report, "ADS_APP_INGESTION_MODE", config.applicationMode);
        inputLine(report, "ADS_POLL_JOB", Boolean.toString(config.pollJob));
        inputLine(report, "ADS_JOB_TIMEOUT_SECONDS", Integer.toString(config.jobTimeoutSeconds));
        inputLine(report, "ADS_POLL_SECONDS", Integer.toString(config.pollSeconds));
        inputLine(report, "ADS_IMPORT_TIMEOUT_SECONDS", Integer.toString(config.importTimeoutSeconds));
        inputLine(report, "ADS_IMPORT_POLL_SECONDS", Integer.toString(config.importPollSeconds));
        inputLine(report, "ADS_HTTP_TIMEOUT_SECONDS", Integer.toString(config.timeoutSeconds));
        inputLine(report, "RETENTION_POLICY_ID", show(config.retentionPolicyId));
        inputLine(report, "ADS_RUN_PLAN", show(config.runPlan));
        inputLine(report, "ADS_METADATA_UPLOAD", show(config.metadataUpload));
        inputLine(report, "ADS_SEARCH_IMPORT", show(config.searchImport));
        inputLine(report, "--dry-run", Boolean.toString(config.dryRun));
        inputLine(report, "--skip-ingestion", Boolean.toString(config.skipIngestion));
        inputLine(report, "--skip-import", Boolean.toString(config.skipImport));
        inputLine(report, "--cleanup", Boolean.toString(config.cleanup));
        report.append("\nResolved from live data\n");
        report.append("-----------------------\n");
        inputLine(report, "group id", show(resolvedGroupId));
        inputLine(report, "profile id", show(resolvedProfileId));
        inputLine(report, "storage type", show(resolvedStorageType));
        inputLine(report, "policy name", show(resolvedPolicyName));
        inputLine(report, "policy id", show(resolvedPolicyId));
        inputLine(report, "application name", show(applicationName));
        inputLine(report, "application id", show(applicationId));
        inputLine(report, "imported application", show(importedApplicationName));
        inputLine(report, "import job", show(importJobName));
        report.append("\nTest cases\n");
        report.append("----------\n");
        int index = 1;
        for (Step step : steps) {
            String status = statusOf(step);
            report.append(index).append(". ").append(step.name).append("\n");
            report.append("   What:   ").append(caseTitle(step.name)).append("\n");
            report.append("   Inputs: ").append(inputsFor(step.name)).append("\n");
            report.append("   Result: ").append(status).append("\n");
            if ("FAIL".equals(status)) {
                report.append("   Reason: ").append(step.detail).append("\n");
            } else {
                report.append("   Detail: ").append(step.detail).append("\n");
            }
            report.append("\n");
            index++;
        }
        report.append("Failures\n");
        report.append("--------\n");
        if (failed == 0) {
            report.append("No failures.\n");
        } else {
            for (Step step : steps) {
                if (!step.pass) {
                    report.append("- ").append(step.name).append(": ").append(step.detail).append("\n");
                }
            }
        }
        return writeReportFile(report.toString());
    }

    private static Path writeConfigReport(String reason) {
        StringBuilder report = new StringBuilder();
        report.append("ADS BE sanity report\n");
        report.append("Finished: ").append(REPORT_TIME.format(Instant.now())).append(" UTC\n");
        report.append("Result:   FAILED\n");
        report.append("\nTest cases\n");
        report.append("----------\n");
        report.append("1. config\n");
        report.append("   What:   Read the environment and arguments\n");
        report.append("   Result: FAIL\n");
        report.append("   Reason: ").append(reason).append("\n");
        report.append("\nFailures\n");
        report.append("--------\n");
        report.append("- config: ").append(reason).append("\n");
        return writeReportFile(report.toString());
    }

    private static Path writeReportFile(String text) {
        try {
            Path dir = Config.scriptDir().resolve("reports");
            Files.createDirectories(dir);
            Path file = dir.resolve("ads-be-sanity-" + REPORT_FILE.format(Instant.now()) + ".txt");
            Files.writeString(file, text, StandardCharsets.UTF_8);
            return file;
        } catch (IOException ex) {
            System.err.println("Report was not written: " + ex.getMessage());
            return null;
        }
    }

    private String inputsFor(String name) {
        if ("authenticate".equals(name)) {
            return "ADS_USERNAME=" + show(config.username)
                    + ", ADS_PASSWORD=" + secret(config.password)
                    + ", ADS_AUTH_TOKEN=" + secret(config.authToken);
        }
        if ("resolveLiveReferences".equals(name)) {
            return "ADS_GROUP_NAME=" + show(config.groupName)
                    + ", INGESTION_PROFILE_NAME=" + show(config.profileName);
        }
        if (name.startsWith("create_")) {
            return "application=" + show(applicationName)
                    + ", ADS_GROUP_NAME=" + show(config.groupName)
                    + ", INGESTION_PROFILE_NAME=" + show(config.profileName);
        }
        if (name.startsWith("upload_")) {
            return "application id=" + show(applicationId);
        }
        if ("import_search".equals(name)) {
            return "application id=" + show(applicationId)
                    + ", file=" + show(config.searchImport)
                    + ", POST /v1/search-service/application/advance-search/import-search";
        }
        if (name.startsWith("wait_")) {
            return "ADS_IMPORT_TIMEOUT_SECONDS=" + config.importTimeoutSeconds
                    + ", ADS_IMPORT_POLL_SECONDS=" + config.importPollSeconds;
        }
        if (name.startsWith("ingest_data_")) {
            return "application=" + show(createdDataApplicationName)
                    + ", mode=INGEST_SOURCE"
                    + ", level=" + show(config.level)
                    + ", schema=" + show(dataSchema)
                    + ", table=" + show(dataTable)
                    + ", source=" + show(dataSource)
                    + ", INGESTION_PROFILE_NAME=" + show(config.profileName);
        }
        if (name.startsWith("ingest_import_")) {
            return "application=" + show(importedApplicationName)
                    + ", mode=INGEST_SOURCE"
                    + ", level=" + show(config.level)
                    + ", schema=" + show(dataSchema)
                    + ", table=" + show(dataTable)
                    + ", source=" + show(dataSource);
        }
        if (name.startsWith("ingest_")) {
            return "application=" + show(applicationName)
                    + ", application id=" + show(applicationId);
        }
        if ("importApplication".equals(name)) {
            return "IMPORT_ZIP_PATH=" + fileInput(config.importZip)
                    + ", ADS_GROUP_NAME=" + show(config.groupName);
        }
        if ("waitForImport".equals(name)) {
            return "import job=" + show(importJobName)
                    + ", application=" + show(importedApplicationName)
                    + ", ADS_IMPORT_TIMEOUT_SECONDS=" + config.importTimeoutSeconds
                    + ", ADS_IMPORT_POLL_SECONDS=" + config.importPollSeconds;
        }
        if ("find_imported_application".equals(name) || "list_searches".equals(name) || name.startsWith("search_")) {
            return "application=" + show(importedApplicationName)
                    + ", application id=" + show(importedApplicationId)
                    + ", payload={\"C_ADDRESS\":\"\"}";
        }
        if ("cleanup".equals(name)) {
            return "application ids=" + createdApplicationIds;
        }
        return "";
    }

    private static String caseTitle(String name) {
        if ("authenticate".equals(name)) {
            return "Sign in and accept the access token";
        }
        if ("resolveLiveReferences".equals(name)) {
            return "Resolve the group, ingestion profile, and storage policy from live data";
        }
        if ("createApplication".equals(name)) {
            return "Create the sanity application";
        }
        if ("importApplication".equals(name)) {
            return "Import an application from the zip";
        }
        if ("waitForImport".equals(name)) {
            return "Wait until application import, metadata upload, and search import are complete";
        }
        if ("cleanup".equals(name)) {
            return "Delete the application created by this run";
        }
        if (name.startsWith("create_")) {
            return "Create a new application";
        }
        if (name.startsWith("upload_")) {
            return "Upload metadata for the new application";
        }
        if ("import_search".equals(name)) {
            return "Import advance searches from the uploaded zip";
        }
        if (name.startsWith("wait_")) {
            return "Wait until the metadata upload finishes";
        }
        if (name.startsWith("ingest_")) {
            return "Ingest " + name.substring("ingest_".length()).replace('_', ' ');
        }
        if ("find_imported_application".equals(name)) {
            return "Find the imported application id";
        }
        if ("list_searches".equals(name)) {
            return "List every saved search on the imported application";
        }
        if (name.startsWith("search_") && name.endsWith("_normal")) {
            return "Execute a saved search";
        }
        if (name.startsWith("search_") && name.endsWith("_background")) {
            return "Execute a saved search in the background";
        }
        if ("ingest".equals(name)) {
            return "Ingestion";
        }
        return name;
    }

    private static String statusOf(Step step) {
        if (!step.pass) {
            return "FAIL";
        }
        if ("skipped".equals(step.detail) || step.detail.startsWith("skipped")) {
            return "SKIPPED";
        }
        return "PASS";
    }

    private static void inputLine(StringBuilder report, String name, String value) {
        report.append(name).append("=").append(value == null ? "" : value).append("\n");
    }

    private static String show(String value) {
        return blank(value) ? "(not set)" : value;
    }

    private static String secret(String value) {
        return blank(value) ? "(not set)" : "(set)";
    }

    private static String fileInput(Path path) {
        if (path == null) {
            return "(not set)";
        }
        String state = Files.isRegularFile(path) ? "file present" : "file missing";
        return path.toAbsolutePath() + " (" + state + ")";
    }

    private static void log(String message) {
        System.out.println(".. " + message);
    }

    private static String jsonField(String body, String field) {
        if (body == null) {
            return null;
        }
        Matcher matcher = JSON_STRING.matcher(body);
        while (matcher.find()) {
            if (field.equals(matcher.group(1))) {
                return matcher.group(2);
            }
        }
        return null;
    }

    private static String firstPresent(String body, String... fields) {
        for (String field : fields) {
            String value = jsonField(body, field);
            if (notBlank(value)) {
                return value;
            }
        }
        return null;
    }

    private String signInBody() {
        return "{"
                + "\"username\":\"" + esc(config.username) + "\","
                + "\"password\":\"" + esc(base64(config.password)) + "\","
                + "\"authenticationType\":\"IN_MEMORY\""
                + "}";
    }

    private static String base64(String value) {
        byte[] bytes = (value == null ? "" : value).getBytes(StandardCharsets.UTF_8);
        return Base64.getEncoder().encodeToString(bytes);
    }

    private static String esc(String value) {
        if (value == null) {
            return "";
        }
        return value
                .replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\r", "\\r")
                .replace("\n", "\\n")
                .replace("\t", "\\t");
    }

    private static String url(String value) {
        return value.replace(" ", "%20");
    }

    private static String query(String value) {
        return URLEncoder.encode(value == null ? "" : value, StandardCharsets.UTF_8);
    }

    private int applicationNameCount;

    private String sanityApplicationName() {
        LocalDateTime moment = LocalDateTime.now().plusSeconds(applicationNameCount);
        applicationNameCount++;
        String dated = "dev_sanity_" + moment.format(DateTimeFormatter.ofPattern("yyyy-MM-dd HH-mm-ss"));
        return fitName(dated);
    }

    private static String fitName(String value) {
        String cleaned = value.replaceAll("[<>\"'`&;\\\\{}\\[\\]:=%$|^~]", "");
        if (cleaned.length() <= MAX_NAME) {
            return cleaned;
        }
        return cleaned.substring(0, MAX_NAME);
    }

    private static String stamp() {
        return Long.toString(System.currentTimeMillis()).substring(5);
    }

    private static String clip(String value) {
        if (value.length() <= 400) {
            return value;
        }
        return value.substring(0, 400) + "...";
    }

    private static boolean retryable(int status) {
        return status == 429 || status == 502 || status == 503 || status == 504;
    }

    private static void sleepQuietly(long seconds) {
        try {
            Thread.sleep(Math.max(1L, seconds) * 1000L);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean blank(String value) {
        return value == null || value.trim().isEmpty();
    }

    private static boolean notBlank(String value) {
        return !blank(value);
    }

    private static String pad(String value, int width) {
        if (value.length() >= width) {
            return value.substring(0, width - 1) + " ";
        }
        StringBuilder builder = new StringBuilder(value);
        while (builder.length() < width) {
            builder.append(' ');
        }
        return builder.toString();
    }

    private static Form form() {
        return new Form();
    }

    private static final class Step {
        private final String name;
        private final boolean pass;
        private final String detail;

        private Step(String name, boolean pass, String detail) {
            this.name = name;
            this.pass = pass;
            this.detail = detail == null ? "" : detail;
        }
    }

    private static final class HttpResult {
        private final int status;
        private final String body;
        private final String url;
        private final String error;

        private HttpResult(int status, String body, String url, String error) {
            this.status = status;
            this.body = body == null ? "" : body;
            this.url = url;
            this.error = error;
        }

        private static HttpResult dry(String url) {
            return new HttpResult(
                    200,
                    "{\"jwtAccessToken\":\"dry-run\",\"jwtRefreshToken\":\"dry-run\",\"id\":\"dry-run\","
                            + "\"applicationStatus\":\"DRAFT\",\"sourceName\":\"dry-run\",\"jobStatus\":\"COMPLETED\"}",
                    url,
                    null);
        }

        private static HttpResult error(String url, String error) {
            return new HttpResult(0, "", url, error);
        }

        private boolean ok() {
            return error == null && status >= 200 && status < 300;
        }

        private String summary() {
            if (error != null) {
                return error + " " + url;
            }
            String flat = body.replace('\n', ' ').replace('\r', ' ');
            Matcher title = Pattern.compile("(?i)<title>\\s*([^<]*?)\\s*</title>").matcher(flat);
            if (title.find()) {
                return status + " " + title.group(1);
            }
            return status + " " + clip(flat);
        }
    }

    private static final class Form {
        private final List<Object> parts = new ArrayList<Object>();

        private Form text(String name, String value) {
            parts.add(new TextPart(name, value));
            return this;
        }

        private Form file(String name, Path path, String contentType) {
            parts.add(new FilePart(name, path, contentType));
            return this;
        }

        private String names() {
            StringBuilder builder = new StringBuilder();
            for (Object part : parts) {
                if (builder.length() > 0) {
                    builder.append(',');
                }
                if (part instanceof TextPart) {
                    builder.append(((TextPart) part).name);
                } else {
                    builder.append(((FilePart) part).name);
                }
            }
            return builder.toString();
        }

        private byte[] bytes(String boundary) throws IOException {
            List<byte[]> chunks = new ArrayList<byte[]>();
            int size = 0;
            byte[] dash = ("--" + boundary + "\r\n").getBytes(StandardCharsets.UTF_8);
            byte[] end = ("--" + boundary + "--\r\n").getBytes(StandardCharsets.UTF_8);
            for (Object part : parts) {
                chunks.add(dash);
                size += dash.length;
                byte[] encoded = part instanceof TextPart
                        ? ((TextPart) part).bytes()
                        : ((FilePart) part).bytes();
                chunks.add(encoded);
                size += encoded.length;
            }
            chunks.add(end);
            size += end.length;
            byte[] all = new byte[size];
            int offset = 0;
            for (byte[] chunk : chunks) {
                System.arraycopy(chunk, 0, all, offset, chunk.length);
                offset += chunk.length;
            }
            return all;
        }
    }

    private static final class TextPart {
        private final String name;
        private final String value;

        private TextPart(String name, String value) {
            this.name = name;
            this.value = value == null ? "" : value;
        }

        private byte[] bytes() {
            String header = "Content-Disposition: form-data; name=\"" + name + "\"\r\n"
                    + "Content-Type: text/plain; charset=UTF-8\r\n\r\n"
                    + value + "\r\n";
            return header.getBytes(StandardCharsets.UTF_8);
        }
    }

    private static final class FilePart {
        private final String name;
        private final Path path;
        private final String contentType;

        private FilePart(String name, Path path, String contentType) {
            this.name = name;
            this.path = path;
            this.contentType = contentType;
        }

        private byte[] bytes() throws IOException {
            String header = "Content-Disposition: form-data; name=\"" + name
                    + "\"; filename=\"" + path.getFileName() + "\"\r\n"
                    + "Content-Type: " + contentType + "\r\n\r\n";
            byte[] head = header.getBytes(StandardCharsets.UTF_8);
            byte[] file = Files.readAllBytes(path);
            byte[] tail = "\r\n".getBytes(StandardCharsets.UTF_8);
            byte[] all = new byte[head.length + file.length + tail.length];
            System.arraycopy(head, 0, all, 0, head.length);
            System.arraycopy(file, 0, all, head.length, file.length);
            System.arraycopy(tail, 0, all, head.length + file.length, tail.length);
            return all;
        }
    }

    private static final class Args {
        private final boolean help;
        private final boolean dryRun;
        private final boolean skipIngestion;
        private final boolean skipImport;
        private final boolean cleanup;

        private Args(boolean help, boolean dryRun, boolean skipIngestion, boolean skipImport, boolean cleanup) {
            this.help = help;
            this.dryRun = dryRun;
            this.skipIngestion = skipIngestion;
            this.skipImport = skipImport;
            this.cleanup = cleanup;
        }

        private static Args parse(String[] args) {
            boolean help = false;
            boolean dryRun = false;
            boolean skipIngestion = false;
            boolean skipImport = false;
            boolean cleanup = false;
            for (int i = 0; i < args.length; i++) {
                String arg = args[i];
                if ("--help".equals(arg) || "-h".equals(arg)) {
                    help = true;
                } else if ("--dry-run".equals(arg)) {
                    dryRun = true;
                } else if ("--skip-ingestion".equals(arg)) {
                    skipIngestion = true;
                } else if ("--skip-import".equals(arg)) {
                    skipImport = true;
                } else if ("--cleanup".equals(arg)) {
                    cleanup = true;
                } else {
                    throwUsage("Unknown argument " + arg);
                }
            }
            return new Args(help, dryRun, skipIngestion, skipImport, cleanup);
        }

        private static void throwUsage(String message) {
            System.err.println(message);
            System.err.println(usage());
            System.exit(2);
        }

        private static String usage() {
            return "java AdsBeSanity [--dry-run] [--skip-ingestion] [--skip-import] [--cleanup]\n"
                    + "The script asks for the ingestion mode before it calls the host.\n"
                    + "ADS_INGESTION_CHOICE=all|data|csv|content|search|data,search   (comma combines modes)\n"
                    + "A report is written to reports/ads-be-sanity-<timestamp>.txt\n"
                    + "ADS_HOST=ads-gcp.platform3solutions.com   (used when ADS_BASE_URL is empty)\n"
                    + "ADS_BASE_URL=https://ads-gcp.platform3solutions.com   (optional full URL)";
        }
    }

    private static final class Config {
        private final String baseUrl;
        private final String username;
        private final String password;
        private final String authToken;
        private final Path metadataJson;
        private final Path importZip;
        private final Path csvPath;
        private final String groupName;
        private final String profileName;
        private final String retentionPolicyId;
        private final String category;
        private final int filesCountPerSet;
        private final boolean validateSource;
        private final String schema;
        private final String table;
        private final String sourcePath;
        private final String ingestionMode;
        private final String applicationMode;
        private final boolean dryRun;
        private final boolean skipIngestion;
        private final boolean skipImport;
        private final boolean cleanup;
        private final String level;
        private final String ingestionChoice;
        private final boolean pollJob;
        private final int jobTimeoutSeconds;
        private final int pollSeconds;
        private final int importTimeoutSeconds;
        private final int importPollSeconds;
        private final int timeoutSeconds;
        private final int searchTimeoutSeconds;
        private final int searchBackgroundTimeoutSeconds;
        private final String runPlan;
        private final String metadataUpload;
        private final String searchImport;

        private Config(
                String baseUrl,
                String username,
                String password,
                String authToken,
                Path metadataJson,
                Path importZip,
                Path csvPath,
                String groupName,
                String profileName,
                String retentionPolicyId,
                String category,
                int filesCountPerSet,
                boolean validateSource,
                String schema,
                String table,
                String sourcePath,
                String ingestionMode,
                String applicationMode,
                boolean dryRun,
                boolean skipIngestion,
                boolean skipImport,
                boolean cleanup,
                String level,
                String ingestionChoice,
                boolean pollJob,
                int jobTimeoutSeconds,
                int pollSeconds,
                int importTimeoutSeconds,
                int importPollSeconds,
                int timeoutSeconds,
                int searchTimeoutSeconds,
                int searchBackgroundTimeoutSeconds,
                String runPlan,
                String metadataUpload,
                String searchImport) {
            this.baseUrl = baseUrl;
            this.username = username;
            this.password = password;
            this.authToken = authToken;
            this.metadataJson = metadataJson;
            this.importZip = importZip;
            this.csvPath = csvPath;
            this.groupName = groupName;
            this.profileName = profileName;
            this.retentionPolicyId = retentionPolicyId;
            this.category = category;
            this.filesCountPerSet = filesCountPerSet;
            this.validateSource = validateSource;
            this.schema = schema;
            this.table = table;
            this.sourcePath = sourcePath;
            this.ingestionMode = ingestionMode;
            this.applicationMode = applicationMode;
            this.dryRun = dryRun;
            this.skipIngestion = skipIngestion;
            this.skipImport = skipImport;
            this.cleanup = cleanup;
            this.level = level;
            this.ingestionChoice = ingestionChoice;
            this.pollJob = pollJob;
            this.jobTimeoutSeconds = jobTimeoutSeconds;
            this.pollSeconds = pollSeconds;
            this.importTimeoutSeconds = importTimeoutSeconds;
            this.importPollSeconds = importPollSeconds;
            this.timeoutSeconds = timeoutSeconds;
            this.searchTimeoutSeconds = searchTimeoutSeconds;
            this.searchBackgroundTimeoutSeconds = searchBackgroundTimeoutSeconds;
            this.runPlan = runPlan;
            this.metadataUpload = metadataUpload;
            this.searchImport = searchImport;
        }

        private List<String> levels() {
            List<String> values = new ArrayList<String>();
            if ("all".equals(level)) {
                values.add("table");
                values.add("schema");
                values.add("application");
                return values;
            }
            values.add(level);
            return values;
        }

        private static Config load(Args args) {
            Map<String, String> env = readEnvFiles();
            Map<String, String> screen = readScreenFile();
            String host = value(env, screen, "ADS_HOST", DEFAULT_HOST);
            String protocol = value(env, screen, "ADS_PROTOCOL", "https");
            String configured = value(env, screen, "ADS_BASE_URL", "");
            String base = apiBase(protocol, host, configured);
            String level = value(env, screen, "ADS_INGESTION_LEVEL", "all").trim().toLowerCase(Locale.ROOT);
            String choice = normalizeChoice(value(env, screen, "ADS_INGESTION_CHOICE", "all"));
            String runPlan = normalizePlan(value(env, screen, "ADS_RUN_PLAN", ""));
            String metadataUpload = value(env, screen, "ADS_METADATA_UPLOAD", "");
            String searchImport = value(env, screen, "ADS_SEARCH_IMPORT", "");
            Path home = scriptDir();
            return new Config(
                    base,
                    value(env, screen, "ADS_USERNAME", ""),
                    value(env, screen, "ADS_PASSWORD", ""),
                    value(env, screen, "ADS_AUTH_TOKEN", ""),
                    presentFile(
                            resolve(home, value(env, screen, "METADATA_JSON_PATH", "../Metadata_Upload/2000_Tables.json")),
                            "Metadata_Upload",
                            "2000_Tables.json"),
                    presentFile(
                            resolve(home, value(env, screen, "IMPORT_ZIP_PATH", "../Import_Application/Tpch.zip")),
                            "Import_Application",
                            "Tpch.zip"),
                    resolve(home, value(env, screen, "ADS_CSV_PATH", "")),
                    value(env, screen, "ADS_GROUP_NAME", "ADP_GROUP_SUPER_ADMINISTRATOR"),
                    value(env, screen, "INGESTION_PROFILE_NAME", ""),
                    value(env, screen, "RETENTION_POLICY_ID", ""),
                    value(env, screen, "APPLICATION_CATEGORY", "Sanity"),
                    parseInt(value(env, screen, "FILES_COUNT_PER_SET", "10"), 10),
                    Boolean.parseBoolean(value(env, screen, "VALIDATE_SOURCE", "false")),
                    value(env, screen, "ADS_SCHEMA", ""),
                    value(env, screen, "ADS_TABLE", ""),
                    value(env, screen, "ADS_SOURCE_PATH", ""),
                    value(env, screen, "ADS_INGESTION_MODE", "INGEST_SOURCE"),
                    value(env, screen, "ADS_APP_INGESTION_MODE", "INGEST_CONTENT"),
                    args.dryRun,
                    args.skipIngestion,
                    args.skipImport,
                    args.cleanup,
                    level,
                    choice,
                    Boolean.parseBoolean(value(env, screen, "ADS_POLL_JOB", "true")),
                    parseInt(value(env, screen, "ADS_JOB_TIMEOUT_SECONDS", "180"), 180),
                    parseInt(value(env, screen, "ADS_POLL_SECONDS", "5"), 5),
                    parseInt(value(env, screen, "ADS_IMPORT_TIMEOUT_SECONDS", "900"), 900),
                    parseInt(value(env, screen, "ADS_IMPORT_POLL_SECONDS", "15"), 15),
                    parseInt(value(env, screen, "ADS_HTTP_TIMEOUT_SECONDS", "60"), 60),
                    parseInt(value(env, screen, "ADS_SEARCH_TIMEOUT_SECONDS", "300"), 300),
                    parseInt(value(env, screen, "ADS_SEARCH_BK_TIMEOUT_SECONDS", "900"), 900),
                    runPlan,
                    metadataUpload,
                    searchImport);
        }

        private static Map<String, String> readScreenFile() {
            Map<String, String> values = new LinkedHashMap<String, String>();
            String explicit = System.getenv("ADS_SCREEN_INPUT");
            if (notBlank(explicit)) {
                loadFile(values, Path.of(explicit));
            }
            return values;
        }

        private static Map<String, String> readEnvFiles() {
            Map<String, String> values = new LinkedHashMap<String, String>();
            Path home = scriptDir();
            loadFile(values, Path.of("ads-be-sanity.env"));
            loadFile(values, Path.of(".env"));
            loadFile(values, home.resolve("ads-be-sanity.env"));
            loadFile(values, home.resolve(".env"));
            String explicit = System.getenv("ADS_ENV_FILE");
            if (notBlank(explicit)) {
                loadFile(values, Path.of(explicit));
            }
            return values;
        }

        private static void loadFile(Map<String, String> values, Path path) {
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

        private static String value(Map<String, String> file, Map<String, String> screen, String key, String fallback) {
            if (screen.containsKey(key)) {
                String fromScreen = screen.get(key);
                return fromScreen == null ? "" : fromScreen.trim();
            }
            String fromProcess = System.getenv(key);
            if (notBlank(fromProcess)) {
                return fromProcess.trim();
            }
            String fromFile = file.get(key);
            if (notBlank(fromFile)) {
                return fromFile.trim();
            }
            return fallback;
        }

        private static Path resolve(Path scriptDirectory, String configured) {
            if (blank(configured)) {
                return null;
            }
            Path given = Path.of(configured);
            if (given.isAbsolute()) {
                return given;
            }
            Path fromWorkdir = Path.of("").toAbsolutePath().resolve(given).normalize();
            if (Files.exists(fromWorkdir)) {
                return fromWorkdir;
            }
            Path fromScript = scriptDirectory.resolve(given).normalize();
            if (Files.exists(fromScript)) {
                return fromScript;
            }
            return fromScript;
        }

        private static Path scriptDir() {
            try {
                URI uri = AdsBeSanity.class.getProtectionDomain().getCodeSource().getLocation().toURI();
                Path path = Path.of(uri);
                if (Files.isDirectory(path)) {
                    return path;
                }
                return path.getParent() == null ? Path.of(".") : path.getParent();
            } catch (Exception ex) {
                return Path.of(".");
            }
        }

        private static Path presentFile(Path resolved, String folder, String name) {
            if (resolved != null && Files.isRegularFile(resolved)) {
                return resolved;
            }
            Path saved = dataFile(folder, name);
            if (Files.isRegularFile(saved)) {
                return saved;
            }
            return resolved == null ? saved : resolved;
        }

        private static String apiBase(String protocol, String host, String configured) {
            String raw = notBlank(configured) ? configured.trim() : joinHost(protocol, host);
            int hash = raw.indexOf('#');
            if (hash >= 0) {
                raw = raw.substring(0, hash);
            }
            int query = raw.indexOf('?');
            if (query >= 0) {
                raw = raw.substring(0, query);
            }
            while (raw.endsWith("/")) {
                raw = raw.substring(0, raw.length() - 1);
            }
            if (raw.toLowerCase(Locale.ROOT).endsWith("/login")) {
                raw = raw.substring(0, raw.length() - "/login".length());
            }
            while (raw.endsWith("/")) {
                raw = raw.substring(0, raw.length() - 1);
            }
            return raw;
        }

        private static String joinHost(String protocol, String host) {
            String value = host == null ? "" : host.trim();
            if (value.startsWith("http://") || value.startsWith("https://")) {
                return value;
            }
            String scheme = blank(protocol) ? "https" : protocol.trim();
            return scheme + "://" + value;
        }

        private static int parseInt(String raw, int fallback) {
            try {
                return Integer.parseInt(raw.trim());
            } catch (NumberFormatException ex) {
                return fallback;
            }
        }
    }
}
