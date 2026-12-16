package com.eduops.beta2.dto.messaging;

import java.util.Map;

public record CommandResultDto(
        CommandResultStatus status,
        Object payload
) {
    public static CommandResultDto success(Object payload) {
        return new CommandResultDto(CommandResultStatus.SUCCESS, payload);
    }

    public static CommandResultDto error(String code, String message, Map<String, String> fieldErrors) {
        return new CommandResultDto(
                CommandResultStatus.ERROR,
                new CommandErrorDto(code, message, fieldErrors)
        );
    }

    public static CommandResultDto error(String code, String message) {
        return error(code, message, null);
    }

    @Override
    public String toString() {
        return "CommandResultDto[status=" + status + "]";
    }
}
