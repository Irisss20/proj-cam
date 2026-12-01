package com.eduops.beta2.mapper.vector;

import com.eduops.beta2.dto.vector.FaceVectorDto;
import com.eduops.beta2.entity.FaceVectorEntity;
import org.mapstruct.Mapper;
import org.mapstruct.ReportingPolicy;

@Mapper(componentModel = "spring", unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface FaceVectorMapper {
    FaceVectorDto toDto(FaceVectorEntity entity);
}
