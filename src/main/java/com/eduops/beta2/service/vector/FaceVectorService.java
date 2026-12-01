package com.eduops.beta2.service.vector;

import com.eduops.beta2.dto.vector.FaceVectorDto;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

public interface FaceVectorService {
    FaceVectorDto save(
            Long orgId,
            Long studentId,
            String modelVersion,
            float[] embedding
    );

    Optional<FaceVectorDto> get(
            Long orgId,
            Long studentId,
            String modelVersion
    );

    List<FaceVectorDto> findForStudents(
            Long orgId,
            Collection<Long> studentIds,
            String modelVersion
    );

    long deleteForStudent(Long orgId, Long studentId);
}
