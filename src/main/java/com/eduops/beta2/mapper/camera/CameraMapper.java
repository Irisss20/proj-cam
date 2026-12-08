package com.eduops.beta2.mapper.camera;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
import com.eduops.beta2.entity.CameraEntity;
import org.mapstruct.Mapper;
import org.mapstruct.Mapping;
import org.mapstruct.MappingTarget;
import org.mapstruct.ReportingPolicy;

@Mapper(componentModel = "spring", unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface CameraMapper {
    CameraDto toDto(CameraEntity entity);

    @Mapping(target = "uuid", ignore = true)
    @Mapping(target = "orgId", ignore = true)
    void update(CameraSaveDto dto, @MappingTarget CameraEntity entity);
}