package com.eduops.beta2.service.camera;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraWriteDto;

import java.util.List;
import java.util.UUID;

public interface CameraService {
    CameraDto create(Long orgId, CameraWriteDto dto);

    CameraDto update(Long orgId, UUID uuid, CameraWriteDto dto);

    CameraDto get(Long orgId, UUID uuid);

    List<CameraDto> list(Long orgId);

    List<CameraDto> activeInRoom(Long orgId, String roomNumber);

    boolean delete(Long orgId, UUID uuid);
}
