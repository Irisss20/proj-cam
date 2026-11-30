package com.eduops.beta2.entity;

import java.util.UUID;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "class_room_cameras")
@Getter
@Setter
@NoArgsConstructor
public class CameraEntity {

    @Id
    @GeneratedValue(strategy = GenerationType.UUID)
    @Column(name = "uuid", nullable = false, updatable = false)
    private UUID uuid;

    @Column(name = "org_id", nullable = false)
    private Long orgId;

    @Column(name = "url", nullable = false, length = 255)
    private String url;

    @Column(name = "room_number", nullable = false, length = 50)
    private String roomNumber;

    @Column(name = "password", length = 255)
    private String password;

    @Column(name = "is_active", nullable = false)
    private boolean active = true;
}
