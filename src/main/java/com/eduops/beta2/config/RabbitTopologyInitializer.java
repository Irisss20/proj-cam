package com.eduops.beta2.config;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.Queue;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class RabbitTopologyInitializer implements ApplicationRunner {
    private final AmqpAdmin admin;
    private final Declarables rabbitTopology;

    @Override
    public void run(ApplicationArguments args) {
        try {
            for (Exchange exchange : rabbitTopology.getDeclarablesByType(Exchange.class)) {
                admin.declareExchange(exchange);
            }
            for (Queue queue : rabbitTopology.getDeclarablesByType(Queue.class)) {
                if (admin.declareQueue(queue) == null) {
                    throw new IllegalStateException("Queue declaration failed: " + queue.getName());
                }
            }
            for (Binding binding : rabbitTopology.getDeclarablesByType(Binding.class)) {
                admin.declareBinding(binding);
            }
            log.info("[RabbitMQ] Startup topology declaration completed");
        } catch (RuntimeException exception) {
            log.error("[RabbitMQ] Startup topology declaration failed; check broker connectivity, permissions and existing declarations");
            throw new IllegalStateException("RabbitMQ topology initialization failed", exception);
        }
    }
}
