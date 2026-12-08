package com.eduops.beta2.dto.camera;

public record CameraSaveDto(
        String url,
        String roomNumber,
        String password,
        boolean active
) {
    @Override
    public String toString() {
        return "CameraSaveDto[redacted]";
    }
}