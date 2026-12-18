package com.industrialoperations.platform.alert;

import java.util.List;
import java.util.UUID;

import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import io.swagger.v3.oas.annotations.media.Content;
import io.swagger.v3.oas.annotations.media.Schema;
import io.swagger.v3.oas.annotations.responses.ApiResponse;

@RestController
@RequestMapping("/api/v1/alerts")
public class AlertController {

    private final AlertService alertService;

    public AlertController(AlertService alertService) {
        this.alertService = alertService;
    }

    @GetMapping
    @ApiResponse(
        responseCode = "200",
        description = "Open alerts matching the status filter. Without a filter, only ACTIVE alerts are returned."
    )
    @ApiResponse(
        responseCode = "400", 
        description = """
                The `status` filter contains a value outside the open set (`ACTIVE`, `ACKNOWLEDGED`) \
                or an empty value. The body carries `rejected` (the offending values; empty for an \
                empty value) and `allowed` (the values the client may send instead). \
                An unknown value such as `FOO` is also rejected with 400, but before reaching the \
                controller, so its body does not include these fields.
                """,
        content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE,
                            schema = @Schema(implementation = ProblemDetail.class)))
    public ResponseEntity<List<AlertResponse>> getOpenAlerts(
            @RequestParam(name = "status", required = false) List<AlertStatus> statuses) {
        List<AlertResponse> alerts = alertService.getOpenAlerts(statuses)
                .stream()
                .map(AlertResponse::from)
                .toList();

        return ResponseEntity.ok(alerts);
    }

    @GetMapping("/machines/{machineId}")
    @ApiResponse(responseCode = "200",
                description = "All alerts of the machine, including RESOLVED, newest first. An unknown machineId returns an empty list, not 404."
    )
    public ResponseEntity<List<AlertResponse>> getAlertsByMachine(@PathVariable UUID machineId) {
        List<AlertResponse> alerts = alertService.getAlertsByMachine(machineId)
                .stream()
                .map(AlertResponse::from)
                .toList();

        return ResponseEntity.ok(alerts);
    }

    @PostMapping("/{alertId}/acknowledge")
    @ApiResponse(
        responseCode = "200",
        description = "The alert was marked ACKNOWLEDGED; the body is its updated state."
    )
    @ApiResponse(
        responseCode = "404",
        description = "Alert not found with given alertId", 
        content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE,
                            schema = @Schema(implementation = ProblemDetail.class)))
    @ApiResponse(
        responseCode = "409", 
        description = """
                The alert cannot be acknowledged in its current state. Two causes, told apart by the body:
                - **Invalid transition**: only `ACTIVE` alerts can be acknowledged; this one is already \
                `ACKNOWLEDGED` or `RESOLVED`. The body carries `currentStatus`. Retrying will not help; \
                show the current state instead.
                - **Concurrent modification**: the alert was changed by another transaction while this \
                request was being processed, and server-side retries were exhausted. The body carries \
                `alertId`. Reload the alert and retry if it is still `ACTIVE`.
                """,
        content = @Content(mediaType = MediaType.APPLICATION_PROBLEM_JSON_VALUE,
                            schema = @Schema(implementation = ProblemDetail.class)))
    public ResponseEntity<AlertResponse> postAcknowledgeAlert(@PathVariable UUID alertId) {
        Alert alertAcknowledged = alertService.acknowledgeAlert(alertId);

        return ResponseEntity.ok(AlertResponse.from(alertAcknowledged));
    }

}
