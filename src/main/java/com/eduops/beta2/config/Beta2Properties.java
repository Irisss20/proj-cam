package com.eduops.beta2.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.util.List;

@ConfigurationProperties(prefix = "beta2")
public record Beta2Properties(List<Long> organizationIds, String workerId) {
    public Beta2Properties {
        if (organizationIds == null || organizationIds.isEmpty()
                || organizationIds.stream().anyMatch(id -> id == null || id <= 0)) {
            throw new IllegalArgumentException("BETA2_ORGANIZATION_IDS must contain positive organization IDs");
        }
        organizationIds = organizationIds.stream().distinct().toList();
        if (workerId == null || workerId.isBlank() || !workerId.matches("[A-Za-z0-9][A-Za-z0-9._-]{0,63}")) {
            throw new IllegalArgumentException("BETA2_WORKER_ID must contain 1-64 letters, digits, dots, underscores or hyphens");
        }
    }
}
