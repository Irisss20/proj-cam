package com.eduops.beta2.repository;

import com.eduops.beta2.entity.FaceVectorEntity;
import org.springframework.data.repository.Repository;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface FaceVectorRepository extends Repository<FaceVectorEntity, Long> {

    FaceVectorEntity save(FaceVectorEntity vector);

    Optional<FaceVectorEntity> findByOrgIdAndStudentIdAndModelVersion(
            Long orgId,
            Long studentId,
            String modelVersion
    );

    List<FaceVectorEntity> findAllByOrgIdAndStudentIdInAndModelVersion(
            Long orgId,
            Collection<Long> studentIds,
            String modelVersion
    );

    @Transactional
    long deleteByOrgIdAndStudentId(Long orgId, Long studentId);
}
