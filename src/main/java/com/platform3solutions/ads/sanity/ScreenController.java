package com.platform3solutions.ads.sanity;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RestController;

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

    @PostMapping("/api/runs")
    public ResponseEntity<Map<String, Object>> start(@RequestBody RunRequest request) {
        try {
            return ResponseEntity.accepted().body(runs.start(request));
        } catch (IllegalArgumentException ex) {
            return ResponseEntity.badRequest().body(Map.of("running", false, "message", ex.getMessage()));
        } catch (IllegalStateException ex) {
            return ResponseEntity.status(HttpStatus.CONFLICT)
                    .body(Map.of("running", true, "message", ex.getMessage()));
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
