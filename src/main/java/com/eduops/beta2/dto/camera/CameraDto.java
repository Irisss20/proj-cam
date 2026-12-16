package com.eduops.beta2.dto.camera;

import java.util.UUID;

public record CameraDto(
        UUID uuid,
        Long orgId,
        String url,
        String roomNumber,
        boolean active
) {
    @Override
    public String toString() {
        return "CameraDto[uuid=" + uuid
                + ", orgId=" + orgId
                + ", roomNumber=" + roomNumber
                + ", active=" + active + "]";
    }
}
