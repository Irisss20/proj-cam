package com.eduops.beta2.repository;

import com.eduops.beta2.entity.FaceVectorEntity;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface FaceVectorRepository extends Repository<FaceVectorEntity, Long> {

    FaceVectorEntity save(FaceVectorEntity vector);

    @Query("""
            select v from FaceVectorEntity v
            where v.orgId = :orgId and v.studentId = :studentId and v.modelVersion = :modelVersion
            """)
    Optional<FaceVectorEntity> findVector(
            @Param("orgId") Long orgId,
            @Param("studentId") Long studentId,
            @Param("modelVersion") String modelVersion);

    @Query("""
            select v from FaceVectorEntity v
            where v.orgId = :orgId and v.studentId in :studentIds and v.modelVersion = :modelVersion
            """)
    List<FaceVectorEntity> findForStudents(
            @Param("orgId") Long orgId,
            @Param("studentIds") Collection<Long> studentIds,
            @Param("modelVersion") String modelVersion);

    @Transactional
    long deleteByOrgIdAndStudentId(Long orgId, Long studentId);
}
