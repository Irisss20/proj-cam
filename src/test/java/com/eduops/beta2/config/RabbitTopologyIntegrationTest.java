package com.eduops.beta2.config;

import java.nio.charset.StandardCharsets;
import java.util.List;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.amqp.rabbit.connection.CachingConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.boot.DefaultApplicationArguments;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named = "RUN_RABBIT_TOPOLOGY_CHECK", matches = "true")
class RabbitTopologyIntegrationTest {
    @Test
    void declaresRoutesDeadLettersAndRedeclares() throws Exception {
        CachingConnectionFactory factory = new CachingConnectionFactory("localhost", 5679);
        factory.setVirtualHost("beta2-topology-check");
        factory.setUsername("guest");
        factory.setPassword("guest");
        try {
            RabbitAdmin admin = new RabbitAdmin(factory);
            var topology = new RabbitConfig().rabbitTopology(new Beta2Properties(List.of(101L, 202L), "test"));
            var initializer = new RabbitTopologyInitializer(admin, topology);
            initializer.run(new DefaultApplicationArguments());
            // Only the dedicated disposable test vhost is used.
            for (String queue : List.of(RabbitConfig.EVENTS_QUEUE, RabbitConfig.TASKS_QUEUE,
                    RabbitConfig.EVENTS_DLQ, RabbitConfig.TASKS_DLQ)) {
                admin.purgeQueue(queue);
            }
            for (String operation : RabbitConfig.CRUD_OPERATIONS) {
                admin.purgeQueue(RabbitConfig.crudQueueName("test", operation));
            }
            Channel channel = factory.createConnection().createChannel(false);
            try {
                channel.confirmSelect();
                for (String targetOperation : RabbitConfig.CRUD_OPERATIONS) {
                    String routingKey = RabbitConfig.crudRoutingKey("test", targetOperation);
                    publish(channel, RabbitConfig.COMMANDS_EXCHANGE, routingKey, "cmd:" + targetOperation);
                    for (String checkedOperation : RabbitConfig.CRUD_OPERATIONS) {
                        String queueName = RabbitConfig.crudQueueName("test", checkedOperation);
                        GetResponse response = channel.basicGet(queueName, true);
                        if (checkedOperation.equals(targetOperation)) {
                            assertEquals("cmd:" + targetOperation, body(response));
                        } else {
                            assertNull(response, "Unexpected routing of " + routingKey + " into " + queueName);
                        }
                    }
                }
                publish(channel, RabbitConfig.COMMANDS_EXCHANGE,
                        RabbitConfig.crudRoutingKey("other", RabbitConfig.OP_CAMERA_CREATE), "foreign-worker");
                for (String operation : RabbitConfig.CRUD_OPERATIONS) {
                    assertNull(channel.basicGet(RabbitConfig.crudQueueName("test", operation), true));
                }

                publish(channel, RabbitConfig.EVENTS_EXCHANGE, "org.101.photo.uploaded", "first");
                publish(channel, RabbitConfig.EVENTS_EXCHANGE, "org.202.camera.created", "second");
                publish(channel, RabbitConfig.EVENTS_EXCHANGE, "org.303.photo.uploaded", "foreign");
                assertEquals("first", body(channel.basicGet(RabbitConfig.EVENTS_QUEUE, true)));
                assertEquals("second", body(channel.basicGet(RabbitConfig.EVENTS_QUEUE, true)));
                assertNull(channel.basicGet(RabbitConfig.EVENTS_QUEUE, true));
                publish(channel, "", RabbitConfig.TASKS_QUEUE, "task");
                assertEquals("task", body(channel.basicGet(RabbitConfig.TASKS_QUEUE, true)));
                checkDeadLetter(channel, "", RabbitConfig.TASKS_QUEUE,
                        RabbitConfig.TASKS_QUEUE, RabbitConfig.TASKS_DLQ);
                checkDeadLetter(channel, RabbitConfig.EVENTS_EXCHANGE, "org.101.camera.deleted",
                        RabbitConfig.EVENTS_QUEUE, RabbitConfig.EVENTS_DLQ);
                publish(channel, "", RabbitConfig.TASKS_QUEUE, "survives-redeclare");
                initializer.run(new DefaultApplicationArguments());
                assertEquals("survives-redeclare", body(channel.basicGet(RabbitConfig.TASKS_QUEUE, true)));
                // Conflicting existing exchange must fail, not be silently ignored.
                admin.deleteExchange(RabbitConfig.EVENTS_EXCHANGE);
                channel.exchangeDeclare(RabbitConfig.EVENTS_EXCHANGE, "direct", true);
                assertThrows(IllegalStateException.class,
                        () -> initializer.run(new DefaultApplicationArguments()));
                admin.deleteExchange(RabbitConfig.EVENTS_EXCHANGE);
                initializer.run(new DefaultApplicationArguments());
            } finally {
                if (channel.isOpen()) channel.close();
            }
        } finally {
            factory.destroy();
        }
    }

    private void publish(Channel channel, String exchange, String key, String body) throws Exception {
        channel.basicPublish(exchange, key, null, body.getBytes(StandardCharsets.UTF_8));
        channel.waitForConfirmsOrDie(5000);
    }

    private String body(GetResponse response) {
        assertNotNull(response, "Expected message");
        return new String(response.getBody(), StandardCharsets.UTF_8);
    }

    private void checkDeadLetter(Channel channel, String exchange, String key,
            String queue, String dlq) throws Exception {
        publish(channel, exchange, key, "rejected");
        GetResponse message = channel.basicGet(queue, false);
        assertNotNull(message);
        channel.basicReject(message.getEnvelope().getDeliveryTag(), false);
        GetResponse dead = null;
        long deadline = System.nanoTime() + 5_000_000_000L;
        while (dead == null && System.nanoTime() < deadline) {
            dead = channel.basicGet(dlq, true);
            if (dead == null) Thread.sleep(50);
        }
        assertEquals("rejected", body(dead));
        assertNotNull(dead.getProps().getHeaders().get("x-death"));
    }
}
