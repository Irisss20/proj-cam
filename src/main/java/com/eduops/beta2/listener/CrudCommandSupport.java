package com.eduops.beta2.listener;

import com.eduops.beta2.config.Beta2Properties;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.support.InfrastructureExceptionClassifier;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.NoSuchElementException;

@Component
@RequiredArgsConstructor
@Slf4j
public class CrudCommandSupport {
    private final Beta2Properties properties;
    private final CommandResultPublisherService resultPublisher;

    public void requireCorrelationId(String correlationId, String operation) {
        if (correlationId == null || correlationId.isBlank()) {
            log.error("[CrudListener] Rejecting {} without correlationId", operation);
            throw new AmqpRejectAndDontRequeueException("Missing correlationId on " + operation);
        }
    }

    public boolean ensureCommandAndOrgAllowed(
            String correlationId,
            Object command,
            Long orgId,
            String operation
    ) {
        if (command == null) {
            log.warn("[CrudListener] Empty payload operation={} correlationId={}", operation, correlationId);
            resultPublisher.publishError(correlationId, "INVALID_COMMAND", "Command payload is required", null);
            return false;
        }
        if (orgId == null) {
            log.warn("[CrudListener] Missing orgId operation={} correlationId={}", operation, correlationId);
            resultPublisher.publishError(correlationId, "INVALID_COMMAND", "orgId is required",
                    Map.of("orgId", "must not be null"));
            return false;
        }
        if (!properties.organizationIds().contains(orgId)) {
            log.warn("[CrudListener] Rejected unassigned organization operation={} correlationId={} orgId={}",
                    operation, correlationId, orgId);
            resultPublisher.publishError(correlationId, "FORBIDDEN_ORGANIZATION",
                    "Organization is not assigned to this worker", null);
            return false;
        }
        return true;
    }

    public boolean requireField(
            String correlationId,
            Object value,
            String fieldName,
            String operation,
            Long orgId
    ) {
        if (value == null) {
            log.warn("[CrudListener] Missing {} operation={} correlationId={} orgId={}",
                    fieldName, operation, correlationId, orgId);
            resultPublisher.publishError(correlationId, "INVALID_COMMAND", fieldName + " is required",
                    Map.of(fieldName, "must not be null"));
            return false;
        }
        return true;
    }

    public void handleReadFailure(
            String correlationId,
            String operation,
            Long orgId,
            RuntimeException exception
    ) {
        if (InfrastructureExceptionClassifier.isTransient(exception)) {
            log.warn("[CrudListener] Transient error on read operation={} correlationId={} orgId={}; will requeue",
                    operation, correlationId, orgId, exception);
            throw exception;
        }
        if (exception instanceof NoSuchElementException) {
            log.warn("[CrudListener] Resource not found operation={} correlationId={} orgId={}",
                    operation, correlationId, orgId);
            resultPublisher.publishError(correlationId, "NOT_FOUND", exception.getMessage(), null);
            return;
        }
        if (exception instanceof DataIntegrityViolationException) {
            log.warn("[CrudListener] Query violated constraints operation={} correlationId={} orgId={}",
                    operation, correlationId, orgId);
            resultPublisher.publishError(correlationId, "INVALID_COMMAND",
                    "Command data violates storage constraints", null);
            return;
        }
        throw exception;
    }
}
