package com.eduops.beta2.service.messaging.impl;

import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.service.messaging.ResultPublishException;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.AmqpException;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Service
@Slf4j
public class CommandResultPublisherServiceImpl implements CommandResultPublisherService {
    private final RabbitTemplate rabbitTemplate;
    private final Duration confirmTimeout;
    private final int maxAttempts;
    private final Duration initialRetryInterval;
    private final double retryMultiplier;
    private final Duration maxRetryInterval;

    @Autowired
    public CommandResultPublisherServiceImpl(
            RabbitTemplate rabbitTemplate,
            @Value("${beta2.rabbit.publish-confirm-timeout:5s}") Duration confirmTimeout,
            @Value("${beta2.rabbit.publish-retry.max-attempts:3}") int maxAttempts,
            @Value("${beta2.rabbit.publish-retry.initial-interval:2s}") Duration initialRetryInterval,
            @Value("${beta2.rabbit.publish-retry.multiplier:2.0}") double retryMultiplier,
            @Value("${beta2.rabbit.publish-retry.max-interval:10s}") Duration maxRetryInterval
    ) {
        if (maxAttempts < 1) {
            throw new IllegalArgumentException("maxAttempts must be >= 1");
        }
        this.rabbitTemplate = rabbitTemplate;
        this.confirmTimeout = confirmTimeout;
        this.maxAttempts = maxAttempts;
        this.initialRetryInterval = initialRetryInterval;
        this.retryMultiplier = retryMultiplier;
        this.maxRetryInterval = maxRetryInterval;
    }

    public CommandResultPublisherServiceImpl(RabbitTemplate rabbitTemplate, Duration confirmTimeout) {
        this(rabbitTemplate, confirmTimeout, 1, Duration.ZERO, 1.0, Duration.ZERO);
    }

    @Override
    public void publishSuccess(String correlationId, Object payload) {
        publish(correlationId, CommandResultDto.success(payload));
    }

    @Override
    public void publishError(String correlationId, String code, String message, Map<String, String> fieldErrors) {
        publish(correlationId, CommandResultDto.error(code, message, fieldErrors));
    }

    @Override
    public void publish(String correlationId, CommandResultDto result) {
        if (correlationId == null || correlationId.isBlank()) {
            log.error("[Messaging] Cannot publish result without correlationId");
            throw new IllegalArgumentException("correlationId must not be blank");
        }
        if (result == null || result.status() == null) {
            log.error("[Messaging] Cannot publish null result correlationId={}", correlationId);
            throw new IllegalArgumentException("result and status must not be null");
        }

        long delayMs = Math.max(0L, initialRetryInterval.toMillis());
        long maxDelayMs = Math.max(delayMs, maxRetryInterval.toMillis());
        ResultPublishException lastFailure = null;

        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                publishOnce(correlationId, result, attempt);
                return;
            } catch (ResultPublishException exception) {
                lastFailure = exception;
                if (attempt >= maxAttempts) {
                    break;
                }
                log.warn("[Messaging] Retrying publish of prepared result correlationId={} attempt={}/{} nextDelayMs={}",
                        correlationId, attempt, maxAttempts, delayMs);
                sleepBeforeRetry(correlationId, delayMs);
                delayMs = Math.min(maxDelayMs, (long) Math.ceil(delayMs * Math.max(1.0, retryMultiplier)));
            }
        }

        throw lastFailure;
    }

    private void publishOnce(String correlationId, CommandResultDto result, int attempt) {
        // Технический ID попытки публикации отделён от correlationId приложения,
        // чтобы параллельные или повторные попытки не конфликтовали в таблице ожиданий Spring AMQP.
        String publishAttemptId = UUID.randomUUID().toString();
        CorrelationData correlationData = new CorrelationData(publishAttemptId);

        try {
            rabbitTemplate.convertAndSend(
                    RabbitConfig.RESULTS_EXCHANGE,
                    RabbitConfig.RESULTS_ROUTING_KEY,
                    result,
                    message -> {
                        message.getMessageProperties().setCorrelationId(correlationId);
                        message.getMessageProperties().setDeliveryMode(MessageDeliveryMode.PERSISTENT);
                        return message;
                    },
                    correlationData
            );
        } catch (AmqpException exception) {
            log.error("[Messaging] Failed to send result correlationId={} attempt={}/{} attemptId={}",
                    correlationId, attempt, maxAttempts, publishAttemptId, exception);
            throw new ResultPublishException("Failed to send command result", exception);
        }

        CorrelationData.Confirm confirm = awaitConfirm(correlationId, publishAttemptId, correlationData);
        if (confirm == null || !confirm.ack()) {
            String reason = confirm == null ? "null confirm" : confirm.reason();
            log.error("[Messaging] Broker NACKed result correlationId={} attempt={}/{} attemptId={} reason={}",
                    correlationId, attempt, maxAttempts, publishAttemptId, reason);
            throw new ResultPublishException("Broker did not confirm command result: " + reason);
        }

        ReturnedMessage returned = correlationData.getReturned();
        if (returned != null) {
            log.error("[Messaging] Result returned as unroutable correlationId={} attempt={}/{} attemptId={} replyCode={} replyText={} exchange={} routingKey={}",
                    correlationId, attempt, maxAttempts, publishAttemptId, returned.getReplyCode(), returned.getReplyText(),
                    returned.getExchange(), returned.getRoutingKey());
            throw new ResultPublishException("Command result was returned as unroutable: " + returned.getReplyText());
        }

        log.info("[Messaging] Published result correlationId={} attempt={}/{} attemptId={} status={}",
                correlationId, attempt, maxAttempts, publishAttemptId, result.status());
    }

    private void sleepBeforeRetry(String correlationId, long delayMs) {
        if (delayMs <= 0) {
            return;
        }
        try {
            Thread.sleep(delayMs);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.error("[Messaging] Interrupted during publish retry backoff correlationId={}", correlationId, exception);
            throw new ResultPublishException("Interrupted during publish retry backoff", exception);
        }
    }

    private CorrelationData.Confirm awaitConfirm(
            String correlationId,
            String publishAttemptId,
            CorrelationData correlationData
    ) {
        try {
            return correlationData.getFuture().get(confirmTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            log.error("[Messaging] Interrupted while waiting for confirm correlationId={} attemptId={}",
                    correlationId, publishAttemptId, exception);
            throw new ResultPublishException("Interrupted while waiting for publisher confirm", exception);
        } catch (TimeoutException exception) {
            log.error("[Messaging] Timed out waiting for confirm correlationId={} attemptId={} timeoutMs={}",
                    correlationId, publishAttemptId, confirmTimeout.toMillis());
            throw new ResultPublishException("Timed out waiting for publisher confirm", exception);
        } catch (ExecutionException exception) {
            log.error("[Messaging] Confirm future failed correlationId={} attemptId={}",
                    correlationId, publishAttemptId, exception.getCause());
            throw new ResultPublishException("Publisher confirm failed", exception.getCause());
        }
    }
}
