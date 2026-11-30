package com.eduops.beta2.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.UniqueConstraint;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.hibernate.annotations.JdbcTypeCode;
import org.hibernate.type.SqlTypes;

@Entity
@Table(name = "vectors", uniqueConstraints = @UniqueConstraint(
        name = "vectors_student_model_unique",
        columnNames = {"org_id", "student_id", "model_version"}))
@Getter
@Setter
@NoArgsConstructor
public class FaceVectorEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "student_id", nullable = false)
    private Long studentId;

    @Column(name = "org_id", nullable = false)
    private Long orgId;

    @Column(name = "model_version", nullable = false, length = 255)
    private String modelVersion;

    @JdbcTypeCode(SqlTypes.ARRAY)
    @Column(name = "vectors", nullable = false, columnDefinition = "real[]")
    private float[] embedding;
}
