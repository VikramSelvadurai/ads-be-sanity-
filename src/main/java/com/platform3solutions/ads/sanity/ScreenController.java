package com.platform3solutions.ads.sanity;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestPart;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.multipart.MultipartFile;

import java.io.IOException;
import java.util.Map;

@RestController
public class ScreenController {

    private final SuiteRunService runs;

    public ScreenController(SuiteRunService runs) {
        this.runs = runs;
    }

    @GetMapping("/api/defaults")
    public Map<String, String> defaults() {
        return runs.defaults();
    }

    @PostMapping(value = "/api/runs", consumes = MediaType.APPLICATION_JSON_VALUE)
    public ResponseEntity<Map<String, Object>> start(@RequestBody RunRequest request) {
        return accepted(request, null, null);
    }

    @PostMapping(value = "/api/runs", consumes = MediaType.MULTIPART_FORM_DATA_VALUE)
    public ResponseEntity<Map<String, Object>> startWithMetadata(
            @RequestPart("request") RunRequest request,
            @RequestPart(value = "metadata", required = false) MultipartFile metadata,
            @RequestPart(value = "searchImport", required = false) MultipartFile searchImport) {
        return accepted(request, metadata, searchImport);
    }

    private ResponseEntity<Map<String, Object>> accepted(
            RunRequest request, MultipartFile metadata, MultipartFile searchImport) {
        try {
            return ResponseEntity.accepted().body(runs.start(request, metadata, searchImport));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("running", false, "message", ex.getMessage()));
        } catch (IllegalStateException ex) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("running", true, "message", ex.getMessage()));
        } catch (IOException ex) {
            String message = ex.getMessage() == null ? "Could not store the uploaded file" : ex.getMessage();
            return ResponseEntity.badRequest().body(Map.of("running", false, "message", message));
        }
    }

    @GetMapping("/api/runs/current")
    public Map<String, Object> current() {
        return runs.status();
    }

    @GetMapping("/api/runs/current/report")
    public String report() throws IOException {
        return runs.reportText();
    }
}
