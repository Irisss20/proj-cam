package com.eduops.beta2.listener;

import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.service.messaging.ResultPublishException;
import com.eduops.beta2.support.InfrastructureExceptionClassifier;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.listener.ListenerExecutionFailedException;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.util.ErrorHandler;

import java.time.Duration;

@Slf4j
public class CommandListenerErrorHandler implements ErrorHandler {
    private final CommandResultPublisherService resultPublisher;
    private final Duration transientRequeueDelay;

    public CommandListenerErrorHandler(
            CommandResultPublisherService resultPublisher,
            Duration transientRequeueDelay
    ) {
        this.resultPublisher = resultPublisher;
        this.transientRequeueDelay = transientRequeueDelay == null || transientRequeueDelay.isNegative()
                ? Duration.ZERO
                : transientRequeueDelay;
    }

    @Override
    public void handleError(Throwable throwable) {
        Throwable cause = unwrap(throwable);

        if (cause instanceof ResultPublishException publishException) {
            throw publishException;
        }
        if (cause instanceof AmqpRejectAndDontRequeueException rejectException) {
            throw rejectException;
        }

        String correlationId = extractCorrelationId(throwable);

        if (cause instanceof MessageConversionException) {
            if (correlationId == null || correlationId.isBlank()) {
                log.error("[Listener] Rejecting malformed command without correlationId");
                throw new AmqpRejectAndDontRequeueException("Malformed command without correlationId", cause);
            }
            log.warn("[Listener] Malformed command payload correlationId={}", correlationId);
            resultPublisher.publishError(correlationId, "INVALID_JSON", "Malformed command payload", null);
            throw new AmqpRejectAndDontRequeueException("Malformed command handled via ERROR result", cause);
        }

        if (InfrastructureExceptionClassifier.isTransient(cause)) {
            log.warn("[Listener] Transient infrastructure failure correlationId={}; delaying requeue by {}ms",
                    correlationId, transientRequeueDelay.toMillis(), cause);
            sleepBeforeRequeue(correlationId);
            if (throwable instanceof RuntimeException runtimeException) {
                throw runtimeException;
            }
            throw new AmqpException("Transient infrastructure failure", cause);
        }

        log.error("[Listener] Unexpected non-transient listener error correlationId={}", correlationId, throwable);
        if (correlationId != null && !correlationId.isBlank()) {
            resultPublisher.publishError(correlationId, "INTERNAL_ERROR",
                    "Unexpected command processing error", null);
            throw new AmqpRejectAndDontRequeueException("Non-transient listener error handled via ERROR result", cause);
        }
        throw new AmqpRejectAndDontRequeueException("Non-transient listener error without correlationId", cause);
    }

    private void sleepBeforeRequeue(String correlationId) {
        long delayMs = transientRequeueDelay.toMillis();
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            log.warn("[Listener] Interrupted during transient requeue delay correlationId={}", correlationId);
        }
    }

    private Throwable unwrap(Throwable throwable) {
        if (throwable instanceof ListenerExecutionFailedException failed && failed.getCause() != null) {
            return failed.getCause();
        }
        return throwable;
    }

    private String extractCorrelationId(Throwable throwable) {
        if (throwable instanceof ListenerExecutionFailedException failed) {
            Message message = failed.getFailedMessage();
            if (message != null && message.getMessageProperties() != null) {
                return message.getMessageProperties().getCorrelationId();
            }
        }
        return null;
    }
}
