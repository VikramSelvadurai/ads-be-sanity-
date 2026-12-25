# How to run the ADS backend sanity script

The runner is one Java program, `AdsBeSanity.java`, in this folder. A JDK 11 or newer is enough. Maven, Gradle, and Python are not required.

It talks to the ADS host over HTTP. The default host is `https://ads-gcp.platform3solutions.com`.

## Prepare

1. Copy the example environment file and fill in the password and the live profile name:

   ```bash
   cd /home/vikram.s/Documents/Test_suite/ads-be-sanity
   cp ads-be-sanity.env.example ads-be-sanity.env
   ```

2. Set at least these values in `ads-be-sanity.env`:

   | Name | What to put |
   |---|---|
   | `ADS_USERNAME` | Sign-in user |
   | `ADS_PASSWORD` | Sign-in password |
   | `INGESTION_PROFILE_NAME` | Exact `ADS_PROFILE.name` on the host |
   | `ADS_SCHEMA` | Schema name, required for table and schema ingestion |
   | `ADS_TABLE` | Table name, required for table ingestion |

   `ADS_GROUP_NAME` already defaults to `ADP_GROUP_SUPER_ADMINISTRATOR`. The script reads that group's id from the live groups API. It does not read `GROUP_ID`, `POLICY_ID`, `DEFAULT_STORAGE_NAME`, or `INGESTION_PROFILE_ID`.

   A value already set in the process environment wins over the same key in the file.

## Run

From this folder:

```bash
./run.sh
```

`run.sh` compiles `AdsBeSanity.java` and starts it. The same run without the shell script:

```bash
javac AdsBeSanity.java
java AdsBeSanity
```

Add the flags after the command. Example:

```bash
./run.sh --dry-run --skip-import
```

## Screen

A local page collects the same inputs and starts this script. It is a Spring Boot app in this folder. The suite class is still `AdsBeSanity`. The page does not replace `./run.sh`.

```bash
./run-screen.sh
```

Then open `http://127.0.0.1:8090`. The page binds to this machine only.

The script builds `build/libs/ads-be-sanity-screen.jar` and starts that jar with `java`. The page stays up after Gradle exits. A Gradle message such as `Did not receive connection preamble` is the build daemon seeing a stray local connection. It is not a failed sanity run, and it is not the page on port 8090.

The form asks for the host, username, password, profile name, group name, and the data schema, table, and source path. Ingestion mode is one choice: data, csv, or content. Run options is one choice. Leave the password blank to use `ads-be-sanity.env`. The page never shows the saved password.

The run option selects the case:

1. Application creation + metadata upload
2. Application creation + metadata upload + Ingestion
3. Application creation + metadata upload + Search_Import + Ingestion
4. Application creation + metadata upload + Ingestion + Search creation
5. Application creation + metadata upload + Ingestion + Search creation + Apply retention
6. Application creation + metadata upload + Ingestion + Search creation + Apply retention + Create purge dispose policy + Dispose purge
7. Application import (with metadata and Search TPCH) + Ingestion
8. Application import (with metadata and Search TPCH) + Ingestion + Apply retention
9. Application import (with metadata and Search TPCH) + Ingestion + Apply retention + Create purge dispose policy + Dispose purge

Every application this suite creates or imports is named `dev_sanity_yyyy-MM-dd HH-mm-ss`, for example `dev_sanity_2026-12-16 13-57-38`. ADS allows 30 characters and rejects `:` in the name, so the time uses hyphens. A later application created in the same second uses the next second. The first choice, application creation plus metadata upload, disables the Ingestion section. The Metadata file is used for application creation. Leave it empty to use `Metadata_Upload/tpch.json`. An application import run keeps `Import_Application/Tpch.zip` and does not use the uploaded file; that field is disabled for the three import choices. Choice 3 shows a Search import file field and requires a `.zip`. After the application is created and the metadata job completes, that zip is posted as form field `file` to `POST /v1/search-service/application/advance-search/import-search?applicationId=<created id>`. The case passes when every `importReport` entry has status `Success`. Ingestion starts after that import. When another choice includes ingestion, the one selected mode runs. The three application import choices also run every saved search on the imported application, once as a normal query and once as a background search. Search creation, apply retention, create purge dispose policy, and dispose purge are part of the later choices. The suite records those cases and does not call their APIs yet. `./run.sh` without `ADS_RUN_PLAN` still uses `--dry-run`, `--skip-ingestion`, `--skip-import`, and `--cleanup`. `ADS_RUN_PLAN=create-metadata-search-import-ingest` selects choice 3 from the terminal. `ADS_SEARCH_IMPORT` is the zip path.

One run at a time. The page shows the script output and the pass, fail, and skipped counts. The report is still `reports/ads-be-sanity-<timestamp>.txt`.

`./run.sh` stays the terminal path. Use it when a screen is not needed.

## What a run does

The script asks for the ingestion mode first. It then runs in this order.

1. **authenticate.** Sign in, or use `ADS_AUTH_TOKEN` when that is set. A rejected token falls back to username and password. The password from the form or `ads-be-sanity.env` is plain text. The sign-in body sends it Base64-encoded, the same way the ADS login page does.
2. **resolveLiveReferences.** Look up `ADS_GROUP_NAME` and `INGESTION_PROFILE_NAME` on the host. The profile supplies the profile id and the storage type. The storage policy is the live policy of that storage type, with the default tier preferred.
3. **metadata upload.** Create an application and upload `Metadata_Upload/2000_Tables.json`. Create another and upload `Multi_schmea_metadata_Upload/MultipleSchema.zip`. Each upload waits until that metadata job completes.
4. **ingest data,** when that mode is selected. Import `Import_Application/Tpch.zip`, wait until application creation, metadata upload, and search import are complete, then call table, schema, and application ingestion. The names and path are the ones entered at the prompt.
5. **ingest csv,** when that mode is selected. For table, then schema, then application: create an application, upload that folder's metadata, wait, then trigger the job with that folder's file.
6. **ingest content,** when that mode is selected. Create an application, upload `CLAIM_SYS_NEW.json`, wait, then trigger application-level content ingestion with `BLOB.zip`.
7. **search,** when that mode is selected. Find the imported application id, list every saved search, then execute each search normally and as a background search.
8. **cleanup.** Only when `--cleanup` is present. Deletes every application this run created with the create API. It does not delete the imported application.

If authenticate fails, the run stops there. If the live lookup fails, the run stops there. Data ingestion starts only after its import wait passes. CSV and content ingestion start only after that level's metadata upload completes. Cleanup still runs when `--cleanup` is present, and it fails when this run created no application.

Schema-level ingestion sends two calls. Pre-validation is the JSON body. The trigger sends that same JSON, plus `"skipValidation":true`, as base64 in `input`. `profileId` is the id resolved from `INGESTION_PROFILE_NAME`. The sample profile id is not written into the script.

```text
POST /v1/ingestion-system/ingestion/pre-validation
{"application":"<imported name>","schema":"DBO","table":"","source":"/rawData/TPCH-DATA-SET/DBO","ingestionMode":"INGEST_SOURCE","profileId":"<live profile id>","filesCountPerSet":10,"validateSource":false,"incomingTopic":"","errorTopic":"","additionalInputBean":{"isValidated":false,"compressionRules":[]},"jobName":"Job_name_<time>","performanceReportEnabled":true}

POST /v1/job-service/system-management/job/trigger
{"input":"<base64 of the same JSON with skipValidation true>","jobType":"Ingestion","isStreaming":false}
```

`ADS_SCHEMA` and `ADS_SOURCE_PATH` supply the schema and source. For schema level, `table` is empty. For table level, `ADS_TABLE` is sent and `isTableLevel` is true.

Every finished run writes a report:

```text
reports/ads-be-sanity-<timestamp>.txt
```

The report lists the inputs, each test case, `PASS`, `FAIL`, or `SKIPPED`, and the reason for each failure. The password and token are recorded only as `(set)` or `(not set)`.

Exit codes:

| Code | Meaning |
|---|---|
| 0 | Every case passed or was skipped |
| 1 | One or more cases failed |
| 2 | Unknown argument, or `ADS_INGESTION_CHOICE` is not `all` or a combination of `data`, `csv`, `content`, and `search` |

## Command options

These are the only arguments. Everything else is an environment value.

### `--help` or `-h`

Prints the short usage text and exits. No host call and no report.

### No flags

This is the live run. The script asks for the mode, signs in, resolves the group and profile, uploads both metadata files, then runs the selected ingestion modes. Created applications stay on the host. Nothing is deleted.

### `--dry-run`

Rehearses the flow on this machine and does not call the host.

- No sign-in, create, metadata upload, ingest, import, or delete is sent.
- Each call that would have been sent is printed with a `DRY` prefix.
- With no username, password, or token, authenticate passes and no credentials are sent.
- Group, profile, and policy ids are placeholders (`dry-run-group`, `dry-run-profile`, `dry-run-policy`).
- Later steps can pass against those placeholders.
- `INGESTION_PROFILE_NAME` is still required. A missing metadata file or import zip still fails that step.
- The report `Mode` line says `dry-run`.

Use this to check the environment, the file paths, and the URLs before a live run.

### `--skip-ingestion`

Job triggers are not started. The report marks each ingest case `SKIPPED`.

Sign-in, the live lookup, both metadata uploads, the data import, and the CSV and content application creates still run. On a live run those applications are created and their metadata is uploaded. No pre-validation or job trigger is sent.

### `--skip-import`

The application import is not started. Ingest data still runs: it creates an application, uploads metadata, and ingests the level selected in the UI (`table`, `schema`, or `application`). CSV and content still run when that mode is selected.

Sign-in, the live lookup, and both metadata uploads still run. On a live run `Tpch.zip` is not uploaded. Search needs that import, so a search run with this flag has no imported application id.

### `--cleanup`

After the other steps, the script deletes every application this run created with the create API:

```text
DELETE /v1/core-system/application/{id}?jobName=Del...
```

`{id}` is each id returned by create. That includes the metadata-upload applications and the CSV and content applications. The imported application is a different application, and this flag does not delete it.

Without this flag, the created applications remain on the host.

If this run created no application, cleanup fails with `no application id to delete`.

With `--dry-run`, each delete URL is printed and the host is not called.

### Flags together

Flags combine. Each one only changes its own step.

| Command | What happens |
|---|---|
| `./run.sh --dry-run` | Full rehearsal of the selected mode. No host calls. Nothing is deleted. |
| `./run.sh --dry-run --skip-ingestion` | Rehearsal. Metadata uploads and creates are printed. Job triggers are skipped. |
| `./run.sh --dry-run --skip-import` | Rehearsal. The application import is skipped. Create, metadata upload, and data ingestion are still printed. |
| `./run.sh --skip-ingestion --skip-import` | Live sign-in, lookup, metadata uploads, and the created data application. No import and no job triggers. |
| `./run.sh --cleanup` | Live run of the selected mode, then delete every application this run created. The imported application remains. |
| `./run.sh --skip-ingestion --cleanup` | Live metadata uploads and import, no job triggers, then delete the created applications. |
| `./run.sh --dry-run --cleanup` | Rehearsal, including the printed deletes. The host is not changed. |

## Environment settings that change the run

### Host

| Name | Default | Reaction |
|---|---|---|
| `ADS_HOST` | `ads-gcp.platform3solutions.com` | Host name used when `ADS_BASE_URL` is empty |
| `ADS_PROTOCOL` | `https` | Scheme used with `ADS_HOST` |
| `ADS_BASE_URL` | `https://<ADS_HOST>` | API root. When set, host and protocol are not used. A pasted `/login` page is removed, so `https://host/login` calls `https://host/v1/...` |

### Ingestion mode

When the terminal can ask, the script prints the choices and waits. Press Enter to keep the value in brackets. When it cannot ask, it uses `ADS_INGESTION_CHOICE` (default `all`) and the data values already in the environment.

| Choice | What runs, in this order |
|---|---|
| `1` or `data` | Ingest data creates an application, uploads metadata, then ingests one level. A table name selects table. An empty table with a schema selects schema. Empty schema and table select application. |
| `2` or `csv` | Ingest csv: table, then schema, then application. Each level creates an application and uploads the metadata in that folder. |
| `3` or `content` | Ingest content: application only. |
| `4` or `all` | Data, then csv, then content, then search. This is the default. |
| `5` or `search` | Import `Tpch.zip` when this run has not already imported it, find that application id, list every saved search, then execute each one. |
| `data,search` and other comma lists | The named modes, in this order: data, csv, content, then search. `1,5` is the same as `data,search`. |

| Mode | Level | Folder | Upload file | Metadata |
|---|---|---|---|---|
| Ingest csv | table | `Table_level_CSV_Ingestion` | `SAKILA-ACTOR-1-00000001.csv` | `SAKILA_metadata.json` |
| Ingest csv | schema | `Schema_level_CSV_Ingestion` | `App_SAKILA.zip` | `SAKILA_metadata.json` |
| Ingest csv | application | `App_Level_CSV_Ingestion` | `App_SAKILA.zip` | `SAKILA_metadata.json` |
| Ingest content | application | `App_level_Content_Ingestion` | `BLOB.zip` | `CLAIM_SYS_NEW.json` |

CSV and content call `POST /v1/job-service/system-management/job/trigger` with `file`, `performanceReportEnabled=true`, and `request`. The mode is `INGEST_CSV_DATA` or `INGEST_CONTENT`. Table level sets `isTableLevel` to true. Schema and table names for CSV come from the metadata file and the CSV file name. Content does not send a schema or table.

Ingest data calls pre-validation, then the same trigger, with mode `INGEST_SOURCE`. Table and schema require the path and schema you entered. Table also requires the table name. `isTableLevel` is true only for table.

`ADS_INGESTION_CHOICE` must be `all`, or one or more of `data`, `csv`, `content`, and `search` separated by commas. Any other value stops the run with exit code 2.

Search calls `GET /v1/core-system/application/id/by-name` for the imported application, then `GET /v1/search-service/application/advance-search/{applicationId}/filter`. Each saved search is posted to `/v1/search-service/application/search/query/{searchId}/{searchType}/execute?page=1&size=10` with form field `request` `{"payload":{"C_ADDRESS":""}}`. The same payload is then scheduled with `POST /v1/search-service/application/background-search/save`. The background job is done when its status is `COMPLETED`. The script then reads `view-search-result` and posts the result URL. A normal search waits up to `ADS_SEARCH_TIMEOUT_SECONDS` (300). A background search waits up to `ADS_SEARCH_BK_TIMEOUT_SECONDS` (900). `--skip-import` leaves search without an application id, so those cases fail.

`ADS_INGESTION_MODE` and `ADS_APP_INGESTION_MODE` are printed in the report. They do not choose the mode. The prompt and `ADS_INGESTION_CHOICE` do. Data always sends `INGEST_SOURCE`. CSV always sends `INGEST_CSV_DATA`. Content always sends `INGEST_CONTENT`.

### Job waiting

| Name | Default | Reaction |
|---|---|---|
| `ADS_POLL_JOB` | `true` | After a trigger is accepted, poll until the job is `COMPLETED` or a terminal failure |
| `ADS_POLL_SECONDS` | `5` | Seconds between ingestion status checks |
| `ADS_IMPORT_TIMEOUT_SECONDS` | `900` | Stop waiting and fail when import, metadata, or search is still running |
| `ADS_IMPORT_POLL_SECONDS` | `15` | Seconds between import completion checks |
| `ADS_HTTP_TIMEOUT_SECONDS` | `60` | Timeout for one HTTP call |

Ingestion has no fixed wait. `ADS_JOB_TIMEOUT_SECONDS` is ignored. The case stays open while the job is `IN_PROGRESS`, `QUEUED`, or any other non-terminal status, and it finishes when the status is `COMPLETED` or a terminal failure. Each check is logged with the elapsed seconds. Import, metadata upload, and search still stop at their own timeouts.

The import check calls the background-job list for the signed-in user, then reads the sub-jobs. Ingestion starts when the import job is `COMPLETED`, metadata upload is `COMPLETED`, and search import is `COMPLETED` when that sub-job exists. `ERROR`, `CANCELLED`, `STOPPED`, and `PARTIALLY_COMPLETED` fail the wait. `--dry-run` prints the check URLs and does not wait.

Set `ADS_POLL_JOB=false` to pass the ingest case as soon as the trigger is accepted. The script does not wait for `COMPLETED`.

Terminal job statuses that fail the case are `FAILED`, `CANCELLED`, `STOPPED`, `ROLLBACK_FAILED`, `REJECTED`, and `PARTIALLY_COMPLETED`.

### Files

Data import uses `IMPORT_ZIP_PATH`. The default is `../Import_Application/Tpch.zip`. When that path is missing, the script uses `Documents/Test_suite/Import_Application/Tpch.zip`. The import step fails when neither file exists.

CSV, content, and the two metadata-upload cases use the folders beside this project when those folders exist, and otherwise the same folders under `/home/vikram.s/Documents/Test_suite`. `METADATA_JSON_PATH` and `ADS_CSV_PATH` are printed in the report. They are not the files those cases upload.

`./run.sh` changes to this folder first. A relative `IMPORT_ZIP_PATH` is resolved from this folder when the file is not in the current directory.

### Other inputs

| Name | Default | Reaction |
|---|---|---|
| `ADS_GROUP_NAME` | `ADP_GROUP_SUPER_ADMINISTRATOR` | Matched to `ADS_USER_GROUP.name`. The live group id is sent on create. Import sends this name. |
| `INGESTION_PROFILE_NAME` | empty | Matched to `ADS_PROFILE.name`. Required. Empty fails the lookup before create. |
| `APPLICATION_CATEGORY` | `Sanity` | Category on the created application |
| `FILES_COUNT_PER_SET` | `10` | Sent on the ingest request |
| `VALIDATE_SOURCE` | `false` | Sent on the ingest request |
| `ADS_SOURCE_PATH` | empty | Source path sent on the ingest request |
| `ADS_AUTH_TOKEN` | empty | Tried before username and password |
| `RETENTION_POLICY_ID` | empty | When set, sent with the create request |
| `ADS_ENV_FILE` | empty | Extra env file to load. Process environment still wins. |
