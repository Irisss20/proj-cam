package com.eduops.beta2.service.camera.impl;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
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
    public CameraDto create(Long orgId, CameraSaveDto dto) {
        CameraEntity entity = new CameraEntity();
        entity.setOrgId(orgId);

        mapper.update(dto, entity);

        CameraDto result = mapper.toDto(repository.save(entity));

        log.info("[Camera] Created orgId={} cameraId={}", orgId, result.uuid());
        return result;
    }

    @Override
    @Transactional
    public CameraDto update(Long orgId, UUID uuid, CameraSaveDto dto) {
        CameraEntity entity = requireCamera(orgId, uuid);

        mapper.update(dto, entity);

        log.info("[Camera] Updated orgId={} cameraId={}", orgId, uuid);
        return mapper.toDto(entity);
    }

    @Override
    public CameraDto get(Long orgId, UUID uuid) {
        return mapper.toDto(
                requireCamera(orgId, uuid)
        );
    }

    @Override
    public List<CameraDto> list(Long orgId) {
        return repository.findAllByOrgIdOrderByUuid(orgId).stream()
                .map(mapper::toDto)
                .toList();
    }

    @Override
    public List<CameraDto> activeInRoom(Long orgId, String roomNumber) {
        return repository.findActiveInRoom(orgId, roomNumber).stream()
                .map(mapper::toDto)
                .toList();
    }

    @Override
    @Transactional
    public boolean delete(Long orgId, UUID uuid) {
        boolean deleted = repository.deleteByOrgIdAndUuid(orgId, uuid) > 0;
        log.info("[Camera] Delete orgId={} cameraId={} deleted={}", orgId, uuid, deleted);
        return deleted;
    }

    private CameraEntity requireCamera(Long orgId, UUID uuid) {
        return repository.findByOrgIdAndUuid(orgId, uuid).orElseThrow(() -> {
            log.warn("[Camera] Not found orgId={} cameraId={}", orgId, uuid);
            return new NoSuchElementException("Camera not found in organization");
        });
    }

}
