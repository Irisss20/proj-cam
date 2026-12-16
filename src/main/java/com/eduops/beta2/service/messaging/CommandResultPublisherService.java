package com.eduops.beta2.service.messaging;

import com.eduops.beta2.dto.messaging.CommandResultDto;

import java.util.Map;

public interface CommandResultPublisherService {
    void publishSuccess(String correlationId, Object payload);

    void publishError(String correlationId, String code, String message, Map<String, String> fieldErrors);

    void publish(String correlationId, CommandResultDto result);
}
