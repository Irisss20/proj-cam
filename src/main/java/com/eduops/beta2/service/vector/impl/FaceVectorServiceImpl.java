package com.eduops.beta2.service.vector.impl;

import com.eduops.beta2.dto.vector.FaceVectorDto;
import com.eduops.beta2.entity.FaceVectorEntity;
import com.eduops.beta2.mapper.vector.FaceVectorMapper;
import com.eduops.beta2.repository.FaceVectorRepository;
import com.eduops.beta2.service.vector.FaceVectorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collection;
import java.util.List;
import java.util.Optional;

@Service
@RequiredArgsConstructor
@Slf4j
@Transactional(readOnly = true)
public class FaceVectorServiceImpl implements FaceVectorService {
    private final FaceVectorRepository repository;
    private final FaceVectorMapper mapper;

    @Override
    @Transactional
    public FaceVectorDto save(
            Long orgId,
            Long studentId,
            String modelVersion,
            float[] embedding
    ) {

        validateId(orgId);
        validateId(studentId);
        validateModel(modelVersion);

        if (embedding == null || embedding.length == 0) throw invalid("embedding must not be empty");

        float[] copy = embedding.clone();

        for (float value : copy) if (!Float.isFinite(value)) throw invalid("embedding must contain finite values");

        FaceVectorEntity entity = repository.findByOrgIdAndStudentIdAndModelVersion(orgId, studentId, modelVersion)
                .orElseGet(FaceVectorEntity::new);

        entity.setOrgId(orgId);
        entity.setStudentId(studentId);
        entity.setModelVersion(modelVersion);
        entity.setEmbedding(copy);

        FaceVectorDto result = mapper.toDto(repository.save(entity));

        log.info("[Vector] Saved orgId={} studentId={}", orgId, studentId);

        return result;
    }

    @Override
    public Optional<FaceVectorDto> get(Long orgId, Long studentId, String modelVersion) {

        validateId(orgId);
        validateId(studentId);
        validateModel(modelVersion);

        return repository.findByOrgIdAndStudentIdAndModelVersion(orgId, studentId, modelVersion).map(mapper::toDto);
    }

    @Override
    public List<FaceVectorDto> findForStudents(Long orgId, Collection<Long> studentIds, String modelVersion) {

        validateId(orgId);
        validateModel(modelVersion);

        if (studentIds == null) throw invalid("studentIds is required");
        studentIds.forEach(this::validateId);
        if (studentIds.isEmpty()) return List.of();

        return repository.findAllByOrgIdAndStudentIdInAndModelVersion(orgId, studentIds, modelVersion)
                .stream().map(mapper::toDto).toList();
    }

    @Override
    @Transactional
    public long deleteForStudent(Long orgId, Long studentId) {

        validateId(orgId);
        validateId(studentId);

        long deleted = repository.deleteByOrgIdAndStudentId(orgId, studentId);

        log.info("[Vector] Deleted orgId={} studentId={} count={}", orgId, studentId, deleted);

        return deleted;
    }

    private void validateId(Long value) {
        if (value == null || value <= 0) throw invalid("organization and student IDs must be positive");
    }

    private void validateModel(String value) {
        if (value == null || value.isBlank() || value.length() > 255)
            throw invalid("modelVersion is blank or too long");
    }

    private IllegalArgumentException invalid(String message) {
        log.warn("[Vector] Invalid input: {}", message);
        return new IllegalArgumentException(message);
    }
}
