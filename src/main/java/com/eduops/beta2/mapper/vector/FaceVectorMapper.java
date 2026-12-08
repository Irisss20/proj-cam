package com.eduops.beta2.mapper.vector;

import com.eduops.beta2.dto.vector.FaceVectorDto;
import com.eduops.beta2.dto.vector.FaceVectorSaveDto;
import com.eduops.beta2.entity.FaceVectorEntity;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingTarget;
import org.mapstruct.ReportingPolicy;

@Mapper(componentModel = "spring", unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface FaceVectorMapper {
    FaceVectorDto toDto(FaceVectorEntity entity);

    @Mapping(target = "id", ignore = true)
    @Mapping(target = "orgId", ignore = true)
    @Mapping(target = "embedding", expression = "java(dto.embedding())")
    void update(FaceVectorSaveDto dto, @MappingTarget FaceVectorEntity entity);
}
