package com.eduops.beta2.service.vector.impl;

import com.eduops.beta2.dto.vector.FaceVectorDto;
import com.eduops.beta2.dto.vector.FaceVectorSaveDto;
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
    public FaceVectorDto save(Long orgId, FaceVectorSaveDto dto) {

        FaceVectorEntity entity = repository.findVector(orgId, dto.studentId(), dto.modelVersion())
                .orElseGet(FaceVectorEntity::new);

        entity.setOrgId(orgId);
        FaceVectorSaveDto preparedDto = new FaceVectorSaveDto(
                dto.studentId(), dto.modelVersion(), dto.embedding().clone()
        );
        mapper.update(preparedDto, entity);

        FaceVectorDto result = mapper.toDto(repository.save(entity));

        log.info("[Vector] Saved orgId={} studentId={}", orgId, dto.studentId());

        return result;
    }

    @Override
    public Optional<FaceVectorDto> get(Long orgId, Long studentId, String modelVersion) {

        return repository.findVector(orgId, studentId, modelVersion).map(mapper::toDto);
    }

    @Override
    public List<FaceVectorDto> findForStudents(Long orgId, Collection<Long> studentIds, String modelVersion) {

        return repository.findForStudents(orgId, studentIds, modelVersion)
                .stream().map(mapper::toDto).toList();
    }

    @Override
    @Transactional
    public long deleteForStudent(Long orgId, Long studentId) {

        long deleted = repository.deleteByOrgIdAndStudentId(orgId, studentId);

        log.info("[Vector] Deleted orgId={} studentId={} count={}", orgId, studentId, deleted);

        return deleted;
    }

}
