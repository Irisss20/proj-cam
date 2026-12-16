package com.eduops.beta2.service.messaging;

import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.service.messaging.impl.CommandResultPublisherServiceImpl;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;
import java.util.function.BiConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

class CommandResultPublisherServiceTest {
    private static final String CORRELATION_ID = "42_1765030000_abc";

    @Test
    void publishesSuccessWithDistinctAttemptIdPersistentDeliveryAndCorrelationId() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        CommandResultPublisherServiceImpl publisher = new CommandResultPublisherServiceImpl(
                template, Duration.ofMillis(200));

        stubPublish(template, (mpp, cd) -> {
            assertNotNull(cd.getId());
            assertNotEquals(CORRELATION_ID, cd.getId());
            Message processed = mpp.postProcessMessage(new Message(new byte[0], new MessageProperties()));
            assertEquals(CORRELATION_ID, processed.getMessageProperties().getCorrelationId());
            assertEquals(MessageDeliveryMode.PERSISTENT, processed.getMessageProperties().getDeliveryMode());
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
        });

        publisher.publishSuccess(CORRELATION_ID, null);
    }

    @Test
    void throwsResultPublishExceptionOnMandatoryNoRouteReturn() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        CommandResultPublisherServiceImpl publisher = new CommandResultPublisherServiceImpl(
                template, Duration.ofMillis(200));

        stubPublish(template, (mpp, cd) -> {
            cd.setReturned(new ReturnedMessage(
                    new Message(new byte[0], new MessageProperties()),
                    312, "NO_ROUTE", RabbitConfig.RESULTS_EXCHANGE, RabbitConfig.RESULTS_ROUTING_KEY));
            cd.getFuture().complete(new CorrelationData.Confirm(true, null));
        });

        assertThrows(ResultPublishException.class,
                () -> publisher.publishError(CORRELATION_ID, "NOT_FOUND", "Camera not found", null));
    }

    @Test
    void throwsResultPublishExceptionOnBrokerNack() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        CommandResultPublisherServiceImpl publisher = new CommandResultPublisherServiceImpl(
                template, Duration.ofMillis(200));

        stubPublish(template, (mpp, cd) -> cd.getFuture().complete(new CorrelationData.Confirm(false, "nack")));

        assertThrows(ResultPublishException.class, () -> publisher.publishSuccess(CORRELATION_ID, null));
    }

    @Test
    void throwsResultPublishExceptionOnConfirmTimeout() {
        RabbitTemplate template = mock(RabbitTemplate.class);
        CommandResultPublisherServiceImpl publisher = new CommandResultPublisherServiceImpl(
                template, Duration.ofMillis(200));

        stubPublish(template, (mpp, cd) -> {
        });

        assertThrows(ResultPublishException.class, () -> publisher.publishSuccess(CORRELATION_ID, null));
    }

    private static void stubPublish(
            RabbitTemplate template,
            BiConsumer<MessagePostProcessor, CorrelationData> handler
    ) {
        doAnswer(invocation -> {
            MessagePostProcessor mpp = invocation.getArgument(3);
            CorrelationData cd = invocation.getArgument(4);
            handler.accept(mpp, cd);
            return null;
        }).when(template).convertAndSend(
                eq(RabbitConfig.RESULTS_EXCHANGE),
                eq(RabbitConfig.RESULTS_ROUTING_KEY),
                any(CommandResultDto.class),
                any(MessagePostProcessor.class),
                any(CorrelationData.class)
        );
    }
}
