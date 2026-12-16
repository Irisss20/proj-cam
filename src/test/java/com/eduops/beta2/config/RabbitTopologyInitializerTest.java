package com.eduops.beta2.config;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.support.converter.SmartMessageConverter;
import org.springframework.boot.DefaultApplicationArguments;

import java.net.ConnectException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;

class RabbitTopologyInitializerTest {

    @Test
    void stopsStartupWhenBrokerCannotBeReached() {
        AmqpAdmin admin = mock(AmqpAdmin.class);
        doThrow(new AmqpConnectException(new ConnectException("Unavailable")))
                .when(admin).declareExchange(any(Exchange.class));
        var topology = new RabbitConfig().rabbitTopology(new Beta2Properties(List.of(101L), "test"));
        var initializer = new RabbitTopologyInitializer(admin, topology);

        assertThrows(IllegalStateException.class, () -> initializer.run(new DefaultApplicationArguments()));
    }

    @Test
    void declaresExactCrudQueuesAndBindingsWithoutDlxOrResultsQueue() {
        var topology = new RabbitConfig().rabbitTopology(new Beta2Properties(List.of(101L), "7"));

        Map<String, Exchange> exchanges = topology.getDeclarablesByType(Exchange.class).stream()
                .collect(Collectors.toMap(Exchange::getName, e -> e));
        Exchange commandsExchange = exchanges.get(RabbitConfig.COMMANDS_EXCHANGE);
        assertNotNull(commandsExchange);
        assertInstanceOf(TopicExchange.class, commandsExchange);
        assertTrue(commandsExchange.isDurable());
        assertFalse(exchanges.containsKey(RabbitConfig.RESULTS_EXCHANGE));

        Map<String, Queue> queues = topology.getDeclarablesByType(Queue.class).stream()
                .collect(Collectors.toMap(Queue::getName, q -> q));
        assertFalse(queues.containsKey("q.monolith.results"));

        List<Binding> commandBindings = topology.getDeclarablesByType(Binding.class).stream()
                .filter(b -> RabbitConfig.COMMANDS_EXCHANGE.equals(b.getExchange()))
                .toList();
        assertEquals(RabbitConfig.CRUD_OPERATIONS.size(), commandBindings.size());

        for (String operation : RabbitConfig.CRUD_OPERATIONS) {
            String expectedQueue = "q.worker.7.crud." + operation;
            String expectedRoutingKey = "worker.7.crud." + operation;

            Queue queue = queues.get(expectedQueue);
            assertNotNull(queue, "Missing CRUD queue " + expectedQueue);
            assertTrue(queue.isDurable());
            assertFalse(queue.getArguments().containsKey("x-dead-letter-exchange"));

            boolean hasExactBinding = commandBindings.stream().anyMatch(b ->
                    expectedQueue.equals(b.getDestination()) && expectedRoutingKey.equals(b.getRoutingKey()));
            assertTrue(hasExactBinding, "Missing exact binding " + expectedRoutingKey + " -> " + expectedQueue);
        }
    }

    @Test
    void jsonConverterIgnoresUnknownFieldsAndForeignTypeIdAndKeepsCorrelationIdOutOfBody() {
        SmartMessageConverter converter = (SmartMessageConverter) new RabbitConfig().rabbitMessageConverter();

        MessageProperties inboundProps = new MessageProperties();
        inboundProps.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        inboundProps.setCorrelationId("42_1765030000_abc");
        inboundProps.setHeader("__TypeId__", "com.edu.edupage.NonExistentMonolithDto");
        inboundProps.setInferredArgumentType(CameraDto.class);
        String json = "{\"uuid\":\"11111111-1111-1111-1111-111111111111\",\"orgId\":42,"
                + "\"url\":\"rtsp://cam\",\"roomNumber\":\"101\",\"active\":true,\"extraUnknownField\":123}";
        Message inbound = new Message(json.getBytes(StandardCharsets.UTF_8), inboundProps);

        Object converted = converter.fromMessage(inbound);
        CameraDto dto = assertInstanceOf(CameraDto.class, converted);
        assertEquals(UUID.fromString("11111111-1111-1111-1111-111111111111"), dto.uuid());
        assertEquals(42L, dto.orgId());
        assertTrue(dto.active());

        MessageProperties outboundProps = new MessageProperties();
        outboundProps.setCorrelationId("42_1765030000_abc");
        Message outbound = converter.toMessage(CommandResultDto.success(null), outboundProps);
        String outboundJson = new String(outbound.getBody(), StandardCharsets.UTF_8);
        assertTrue(outboundJson.contains("\"status\":\"SUCCESS\""));
        assertFalse(outboundJson.contains("correlationId"));
        assertEquals("42_1765030000_abc", outbound.getMessageProperties().getCorrelationId());
    }
}
