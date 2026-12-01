package com.eduops.beta2.repository;

import com.eduops.beta2.entity.CameraEntity;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

public interface CameraRepository extends Repository<CameraEntity, UUID> {

    CameraEntity save(CameraEntity camera);

    Optional<CameraEntity> findByOrgIdAndUuid(Long orgId, UUID uuid);

    List<CameraEntity> findAllByOrgIdOrderByUuid(Long orgId);

    List<CameraEntity> findAllByOrgIdAndRoomNumberAndActiveTrueOrderByUuid(
            Long orgId, String roomNumber);

    @Transactional
    long deleteByOrgIdAndUuid(Long orgId, UUID uuid);
}
