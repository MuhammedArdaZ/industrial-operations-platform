package com.industrialoperations.platform.alert;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

import io.swagger.v3.oas.annotations.media.Schema;

public record AlertResponse(
        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) UUID id,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) UUID machineId,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) String sensorId,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) AlertRuleType ruleType,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) AlertSeverity severity,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) AlertStatus status,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) BigDecimal currentValue,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) BigDecimal thresholdValue,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) String message,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) Instant triggeredAt,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, nullable = true, description = "Set when the alert is resolved; null while ACTIVE or ACKNOWLEDGED.") Instant resolvedAt,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED, nullable = true, description = "Set when an operator acknowledges the alert; null while ACTIVE, and on RESOLVED alerts that were resolved without being acknowledged.") 
        Instant acknowledgedAt,

        @Schema(requiredMode = Schema.RequiredMode.REQUIRED) Long version) {

    public static AlertResponse from(Alert alert) {
        return new AlertResponse(
                alert.getId(),
                alert.getMachineId(),
                alert.getSensorId(),
                alert.getRuleType(),
                alert.getSeverity(),
                alert.getStatus(),
                alert.getCurrentValue(),
                alert.getThresholdValue(),
                alert.getMessage(),
                alert.getTriggeredAt(),
                alert.getResolvedAt(),
                alert.getAcknowledgedAt(),
                alert.getVersion());
    }
}
