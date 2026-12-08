package com.eduops.beta2.facade;

import java.util.List;
import java.util.UUID;
import com.eduops.beta2.config.Beta2Properties;
import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
import com.eduops.beta2.service.camera.CameraService;
import com.eduops.beta2.service.vector.FaceVectorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class CameraFacade {
    private final Beta2Properties properties;
    private final CameraService cameraService;
    private final FaceVectorService vectorService;

    public CameraDto create(Long orgId, CameraSaveDto dto) {
        requireOrganization(orgId);
        return cameraService.create(orgId, dto);
    }

    public CameraDto update(Long orgId, UUID cameraId, CameraSaveDto dto) {
        requireOrganization(orgId);
        return cameraService.update(orgId, cameraId, dto);
    }

    public boolean delete(Long orgId, UUID uuid) {
        requireOrganization(orgId);
        return cameraService.delete(orgId, uuid);
    }

    public List<CameraDto> list(Long orgId) {
        requireOrganization(orgId);
        return cameraService.list(orgId);
    }

    public long deleteVectors(Long orgId, Long studentId) {
        requireOrganization(orgId);
        return vectorService.deleteForStudent(orgId, studentId);
    }

    private void requireOrganization(Long orgId) {
        if (orgId == null || !properties.organizationIds().contains(orgId)) {
            log.warn("[CameraFacade] Rejected organization orgId={}", orgId);
            throw new IllegalArgumentException("Organization is not assigned to this worker");
        }
    }
}
