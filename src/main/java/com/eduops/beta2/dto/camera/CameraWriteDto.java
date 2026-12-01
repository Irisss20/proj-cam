package com.eduops.beta2.dto.camera;

public record CameraWriteDto(
        String url,
        String roomNumber,
        String password,
        boolean active
) {
    @Override
    public String toString() {
        return "CameraWriteDto[redacted]";
    }
}
