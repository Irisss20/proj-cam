package com.eduops.beta2.listener;

import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.dto.vector.VectorDeleteCommandDto;
import com.eduops.beta2.service.journal.CrudCommandJournalService;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.service.vector.FaceVectorService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class VectorCrudListener {
    private final FaceVectorService vectorService;
    private final CrudCommandJournalService journalService;
    private final CommandResultPublisherService resultPublisher;
    private final CrudCommandSupport support;

    @RabbitListener(queues = "q.worker.${beta2.worker-id}.crud." + RabbitConfig.OP_VECTOR_DELETE)
    public void onVectorDelete(
            VectorDeleteCommandDto command,
            @Header(name = AmqpHeaders.CORRELATION_ID, required = false) String correlationId
    ) {
        support.requireCorrelationId(correlationId, RabbitConfig.OP_VECTOR_DELETE);
        if (!support.ensureCommandAndOrgAllowed(
                correlationId, command, command == null ? null : command.orgId(), RabbitConfig.OP_VECTOR_DELETE)
                || !support.requireField(
                        correlationId, command.studentId(), "studentId", RabbitConfig.OP_VECTOR_DELETE, command.orgId())) {
            return;
        }

        String requestHash = journalService.computeHash(
                RabbitConfig.OP_VECTOR_DELETE,
                command.orgId(),
                command.studentId()
        );

        CommandResultDto result = journalService.executeVoidMutation(
                command.orgId(),
                correlationId,
                RabbitConfig.OP_VECTOR_DELETE,
                requestHash,
                () -> vectorService.deleteForStudent(command.orgId(), command.studentId())
        );
        resultPublisher.publish(correlationId, result);
    }
}
