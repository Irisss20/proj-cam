package com.eduops.beta2.config;

import java.util.List;
import java.net.ConnectException;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Exchange;
import org.springframework.boot.DefaultApplicationArguments;
import static org.junit.jupiter.api.Assertions.assertThrows;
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
}