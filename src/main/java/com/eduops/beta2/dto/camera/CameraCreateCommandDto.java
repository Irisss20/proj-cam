package com.eduops.beta2.dto.camera;

public record CameraCreateCommandDto(
        Long orgId,
        String url,
        String roomNumber,
        String password,
        Boolean active
) {
    @Override
    public String toString() {
        return "CameraCreateCommandDto[orgId=" + orgId + ", roomNumber=" + roomNumber + ", active=" + active + "]";
    }
}
