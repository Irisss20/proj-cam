package com.eduops.beta2.service.journal;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;

import java.util.function.Supplier;

public interface CrudCommandJournalService {

    CommandResultDto executeCameraMutation(
            Long orgId,
            String correlationId,
            String operation,
            String requestHash,
            String originalUrl,
            Supplier<CameraDto> action
    );

    CommandResultDto executeVoidMutation(
            Long orgId,
            String correlationId,
            String operation,
            String requestHash,
            Runnable action
    );

    String computeHash(String operation, Long orgId, Object... fields);
}
