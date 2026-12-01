package com.eduops.beta2.dto.camera;

import java.util.UUID;

public record CameraDto(
        UUID uuid,
        Long orgId,
        String url,
        String roomNumber,
        boolean active
) {
}
