package com.eduops.beta2.service.messaging;

public class ResultPublishException extends RuntimeException {
    public ResultPublishException(String message) {
        super(message);
    }

    public ResultPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
