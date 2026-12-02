package com.eduops.beta2.config;

import java.util.ArrayList;
import java.util.List;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
public class RabbitConfig {
    //Маршрутизатор, exchange для сообщений из EduOps
    public static final String EVENTS_EXCHANGE = "eduops.hooks";
    //Очередь ивентов
    public static final String EVENTS_QUEUE = "beta2.events.queue";
    //Очередь тасков
    public static final String TASKS_QUEUE = "beta2.tasks.queue";
    //Dead Letter Exchange - маршрутизатор мертвых сообщений
    public static final String DLX = "beta2.dlx";
    //Хранилище метвых сообщений ивентов
    public static final String EVENTS_DLQ = "beta2.events.dlq";
    //Хранилище метвых сообщений тасков
    public static final String TASKS_DLQ = "beta2.tasks.dlq";

    @Bean
    public Declarables rabbitTopology(Beta2Properties properties) {

        TopicExchange eventsExchange = new TopicExchange(EVENTS_EXCHANGE, true, false);
        DirectExchange deadLetterExchange = new DirectExchange(DLX, true, false);

        Queue events = QueueBuilder.durable(EVENTS_QUEUE)
                .deadLetterExchange(DLX).deadLetterRoutingKey(EVENTS_DLQ).build();
        Queue tasks = QueueBuilder.durable(TASKS_QUEUE)
                .deadLetterExchange(DLX).deadLetterRoutingKey(TASKS_DLQ).build();
        Queue eventsDlq = QueueBuilder.durable(EVENTS_DLQ).build();
        Queue tasksDlq = QueueBuilder.durable(TASKS_DLQ).build();
        List<Declarable> declarations = new ArrayList<>(List.of(
                eventsExchange, deadLetterExchange, events, tasks, eventsDlq, tasksDlq,
                BindingBuilder.bind(eventsDlq).to(deadLetterExchange).with(EVENTS_DLQ),
                BindingBuilder.bind(tasksDlq).to(deadLetterExchange).with(TASKS_DLQ)));

        for (Long orgId : properties.organizationIds()) {
            declarations.add(BindingBuilder.bind(events).to(eventsExchange).with("org." + orgId + ".#"));
        }
        return new Declarables(declarations);
    }
}
