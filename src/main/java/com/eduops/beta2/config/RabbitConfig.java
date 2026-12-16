package com.eduops.beta2.config;

import com.eduops.beta2.listener.CommandListenerErrorHandler;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.amqp.rabbit.config.SimpleRabbitListenerContainerFactory;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.support.converter.JacksonJavaTypeMapper;
import org.springframework.amqp.support.converter.JacksonJsonMessageConverter;
import org.springframework.amqp.support.converter.MessageConverter;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.amqp.autoconfigure.SimpleRabbitListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods = false)
public class RabbitConfig {
    // --- Новая топология CRUD-команд и сведений о результатах ---
    public static final String COMMANDS_EXCHANGE = "eduops.commands";
    public static final String RESULTS_EXCHANGE = "eduops.results";
    public static final String RESULTS_ROUTING_KEY = "monolith.result";

    public static final String OP_CAMERA_CREATE = "camera.create";
    public static final String OP_CAMERA_UPDATE = "camera.update";
    public static final String OP_CAMERA_DELETE = "camera.delete";
    public static final String OP_CAMERA_LIST = "camera.list";
    public static final String OP_VECTOR_DELETE = "vector.delete";

    public static final List<String> CRUD_OPERATIONS = List.of(
            OP_CAMERA_CREATE,
            OP_CAMERA_UPDATE,
            OP_CAMERA_DELETE,
            OP_CAMERA_LIST,
            OP_VECTOR_DELETE
    );

    // --- Прежняя топология (сохранена до отдельного перехода; eduops.hooks может использоваться для фото) ---
    public static final String EVENTS_EXCHANGE = "eduops.hooks";
    public static final String EVENTS_QUEUE = "beta2.events.queue";
    public static final String TASKS_QUEUE = "beta2.tasks.queue";
    public static final String DLX = "beta2.dlx";
    public static final String EVENTS_DLQ = "beta2.events.dlq";
    public static final String TASKS_DLQ = "beta2.tasks.dlq";

    public static String crudRoutingKey(String workerId, String operation) {
        return "worker." + workerId + ".crud." + operation;
    }

    public static String crudQueueName(String workerId, String operation) {
        return "q." + crudRoutingKey(workerId, operation);
    }

    @Bean
    public MessageConverter rabbitMessageConverter() {
        JsonMapper jsonMapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
        JacksonJsonMessageConverter converter = new JacksonJsonMessageConverter(jsonMapper);
        converter.setTypePrecedence(JacksonJavaTypeMapper.TypePrecedence.INFERRED);
        converter.setAlwaysConvertToInferredType(true);
        return converter;
    }

    @Bean
    public SimpleRabbitListenerContainerFactory rabbitListenerContainerFactory(
            SimpleRabbitListenerContainerFactoryConfigurer configurer,
            ConnectionFactory connectionFactory,
            CommandResultPublisherService resultPublisher,
            @Value("${beta2.rabbit.transient-requeue-delay:2s}") Duration transientRequeueDelay
    ) {
        SimpleRabbitListenerContainerFactory factory = new SimpleRabbitListenerContainerFactory();
        configurer.configure(factory, connectionFactory);
        factory.setErrorHandler(new CommandListenerErrorHandler(resultPublisher, transientRequeueDelay));
        return factory;
    }

    @Bean
    public Declarables rabbitTopology(Beta2Properties properties) {
        List<Declarable> declarations = new ArrayList<>();
        declarations.addAll(crudDeclarations(properties));
        declarations.addAll(legacyDeclarations(properties));
        return new Declarables(declarations);
    }

    private List<Declarable> crudDeclarations(Beta2Properties properties) {
        TopicExchange commandsExchange = new TopicExchange(COMMANDS_EXCHANGE, true, false);
        List<Declarable> declarations = new ArrayList<>();
        declarations.add(commandsExchange);

        // eduops.results (рабочий вариант: direct) и q.monolith.results здесь не объявляются:
        // очередью результатов владеет монолит, а exchange результатов не объявляется вслепую до сверки.
        for (String operation : CRUD_OPERATIONS) {
            String routingKey = crudRoutingKey(properties.workerId(), operation);
            String queueName = crudQueueName(properties.workerId(), operation);
            Queue queue = QueueBuilder.durable(queueName).build();
            declarations.add(queue);
            declarations.add(BindingBuilder.bind(queue).to(commandsExchange).with(routingKey));
        }
        return declarations;
    }

    private List<Declarable> legacyDeclarations(Beta2Properties properties) {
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
        return declarations;
    }
}
