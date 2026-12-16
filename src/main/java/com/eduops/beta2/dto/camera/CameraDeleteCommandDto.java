package com.eduops.beta2.dto.camera;

import java.util.UUID;

public record CameraDeleteCommandDto(
        Long orgId,
        UUID uuid
) {
}
