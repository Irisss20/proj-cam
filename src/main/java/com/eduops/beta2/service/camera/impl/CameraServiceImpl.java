package com.eduops.beta2.service.camera.impl;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraWriteDto;
import com.eduops.beta2.entity.CameraEntity;
import com.eduops.beta2.mapper.camera.CameraMapper;
import com.eduops.beta2.repository.CameraRepository;
import com.eduops.beta2.service.camera.CameraService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.NoSuchElementException;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class CameraServiceImpl implements CameraService {
    private final CameraRepository repository;
    private final CameraMapper mapper;

    @Override
    @Transactional
    public CameraDto create(Long orgId, CameraWriteDto dto) {

        validateOrg(orgId);
        validate(dto);

        CameraEntity entity = new CameraEntity();
        entity.setOrgId(orgId);

        mapper.update(dto, entity);
        CameraDto result = mapper.toDto(repository.save(entity));
        log.info("[Camera] Created orgId={} cameraId={}", orgId, result.uuid());
        return result;
    }

    @Override
    @Transactional
    public CameraDto update(Long orgId, UUID uuid, CameraWriteDto dto) {

        validate(dto);
        CameraEntity entity = requireCamera(orgId, uuid);

        mapper.update(dto, entity);

        log.info("[Camera] Updated orgId={} cameraId={}", orgId, uuid);

        return mapper.toDto(entity);
    }

    @Override
    public CameraDto get(Long orgId, UUID uuid) {
        return mapper.toDto(requireCamera(orgId, uuid));
    }

    @Override
    public List<CameraDto> list(Long orgId) {
        validateOrg(orgId);
        return repository.findAllByOrgIdOrderByUuid(orgId).stream().map(mapper::toDto).toList();
    }

    @Override
    public List<CameraDto> activeInRoom(Long orgId, String roomNumber) {
        validateOrg(orgId);
        requireText(roomNumber, 50, "roomNumber");
        return repository.findAllByOrgIdAndRoomNumberAndActiveTrueOrderByUuid(orgId, roomNumber)
                .stream().map(mapper::toDto).toList();
    }

    @Override
    @Transactional
    public boolean delete(Long orgId, UUID uuid) {
        validateOrg(orgId);
        if (uuid == null) throw invalid("uuid is required");
        boolean deleted = repository.deleteByOrgIdAndUuid(orgId, uuid) > 0;
        log.info("[Camera] Delete orgId={} cameraId={} deleted={}", orgId, uuid, deleted);
        return deleted;
    }

    private CameraEntity requireCamera(Long orgId, UUID uuid) {

        validateOrg(orgId);

        if (uuid == null) throw invalid("uuid is required");

        return repository.findByOrgIdAndUuid(orgId, uuid).orElseThrow(() -> {
            log.warn("[Camera] Not found orgId={} cameraId={}", orgId, uuid);
            return new NoSuchElementException("Camera not found in organization");
        });
    }

    private void validateOrg(Long orgId) {
        if (orgId == null || orgId <= 0) throw invalid("orgId must be positive");
    }

    private void validate(CameraWriteDto dto) {
        if (dto == null) throw invalid("camera is required");
        requireText(dto.url(), 255, "url");
        requireText(dto.roomNumber(), 50, "roomNumber");
        if (dto.password() != null && dto.password().length() > 255) throw invalid("password exceeds 255 characters");
    }

    private void requireText(String value, int limit, String field) {
        if (value == null || value.isBlank() || value.length() > limit) throw invalid(field + " is blank or too long");
    }

    private IllegalArgumentException invalid(String message) {
        log.warn("[Camera] Invalid input: {}", message);
        return new IllegalArgumentException(message);
    }
}
