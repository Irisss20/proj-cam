package com.eduops.beta2.dto.vector;

public record FaceVectorDto(
        Long id,
        Long orgId,
        Long studentId,
        String modelVersion,
        float[] embedding
) {
    public FaceVectorDto {
        embedding = embedding == null ? null : embedding.clone();
    }

    @Override
    public float[] embedding() {
        return embedding == null ? null : embedding.clone();
    }

    @Override
    public String toString() {
        return "FaceVectorDto[id=" + id + ", studentId=" + studentId + "]";
    }
}
