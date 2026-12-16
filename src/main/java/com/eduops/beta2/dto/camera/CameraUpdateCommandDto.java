package com.eduops.beta2.dto.camera;

import java.util.UUID;

public record CameraUpdateCommandDto(
        Long orgId,
        UUID uuid,
        String url,
        String roomNumber,
        String password,
        Boolean active
) {
    @Override
    public String toString() {
        return "CameraUpdateCommandDto[orgId=" + orgId
                + ", uuid=" + uuid
                + ", roomNumber=" + roomNumber
                + ", active=" + active + "]";
    }
}
