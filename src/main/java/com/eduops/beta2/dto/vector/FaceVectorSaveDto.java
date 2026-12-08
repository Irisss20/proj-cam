package com.eduops.beta2.dto.vector;

public record FaceVectorSaveDto(
        Long studentId,
        String modelVersion,
        float[] embedding
) {
}