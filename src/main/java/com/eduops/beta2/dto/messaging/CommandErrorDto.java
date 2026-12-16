package com.eduops.beta2.dto.messaging;

import java.util.Map;

public record CommandErrorDto(
        String code,
        String message,
        Map<String, String> fieldErrors
) {
}
