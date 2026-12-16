package com.eduops.beta2.listener;

import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.camera.CameraCreateCommandDto;
import com.eduops.beta2.dto.camera.CameraDeleteCommandDto;
import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraListCommandDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
import com.eduops.beta2.dto.camera.CameraUpdateCommandDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.service.camera.CameraService;
import com.eduops.beta2.service.journal.CrudCommandJournalService;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
@RequiredArgsConstructor
@Slf4j
public class CameraCrudListener {
    private final CameraService cameraService;
    private final CrudCommandJournalService journalService;
    private final CommandResultPublisherService resultPublisher;
    private final CrudCommandSupport support;

    @RabbitListener(queues = "q.worker.${beta2.worker-id}.crud." + RabbitConfig.OP_CAMERA_CREATE)
    public void onCameraCreate(
            CameraCreateCommandDto command,
            @Header(name = AmqpHeaders.CORRELATION_ID, required = false) String correlationId
    ) {
        support.requireCorrelationId(correlationId, RabbitConfig.OP_CAMERA_CREATE);
        if (!support.ensureCommandAndOrgAllowed(
                correlationId, command, command == null ? null : command.orgId(), RabbitConfig.OP_CAMERA_CREATE)
                || !support.requireField(
                        correlationId, command.active(), "active", RabbitConfig.OP_CAMERA_CREATE, command.orgId())) {
            return;
        }

        CameraSaveDto saveDto = new CameraSaveDto(
                command.url(),
                command.roomNumber(),
                command.password(),
                command.active()
        );
        String requestHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_CREATE,
                command.orgId(),
                command.url(),
                command.roomNumber(),
                command.password(),
                command.active()
        );

        CommandResultDto result = journalService.executeCameraMutation(
                command.orgId(),
                correlationId,
                RabbitConfig.OP_CAMERA_CREATE,
                requestHash,
                command.url(),
                () -> cameraService.create(command.orgId(), saveDto)
        );
        resultPublisher.publish(correlationId, result);
    }

    @RabbitListener(queues = "q.worker.${beta2.worker-id}.crud." + RabbitConfig.OP_CAMERA_UPDATE)
    public void onCameraUpdate(
            CameraUpdateCommandDto command,
            @Header(name = AmqpHeaders.CORRELATION_ID, required = false) String correlationId
    ) {
        support.requireCorrelationId(correlationId, RabbitConfig.OP_CAMERA_UPDATE);
        if (!support.ensureCommandAndOrgAllowed(
                correlationId, command, command == null ? null : command.orgId(), RabbitConfig.OP_CAMERA_UPDATE)
                || !support.requireField(
                        correlationId, command.uuid(), "uuid", RabbitConfig.OP_CAMERA_UPDATE, command.orgId())
                || !support.requireField(
                        correlationId, command.active(), "active", RabbitConfig.OP_CAMERA_UPDATE, command.orgId())) {
            return;
        }

        CameraSaveDto saveDto = new CameraSaveDto(
                command.url(),
                command.roomNumber(),
                command.password(),
                command.active()
        );
        String requestHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_UPDATE,
                command.orgId(),
                command.uuid(),
                command.url(),
                command.roomNumber(),
                command.password(),
                command.active()
        );

        CommandResultDto result = journalService.executeCameraMutation(
                command.orgId(),
                correlationId,
                RabbitConfig.OP_CAMERA_UPDATE,
                requestHash,
                command.url(),
                () -> cameraService.update(command.orgId(), command.uuid(), saveDto)
        );
        resultPublisher.publish(correlationId, result);
    }

    @RabbitListener(queues = "q.worker.${beta2.worker-id}.crud." + RabbitConfig.OP_CAMERA_DELETE)
    public void onCameraDelete(
            CameraDeleteCommandDto command,
            @Header(name = AmqpHeaders.CORRELATION_ID, required = false) String correlationId
    ) {
        support.requireCorrelationId(correlationId, RabbitConfig.OP_CAMERA_DELETE);
        if (!support.ensureCommandAndOrgAllowed(
                correlationId, command, command == null ? null : command.orgId(), RabbitConfig.OP_CAMERA_DELETE)
                || !support.requireField(
                        correlationId, command.uuid(), "uuid", RabbitConfig.OP_CAMERA_DELETE, command.orgId())) {
            return;
        }

        String requestHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_DELETE,
                command.orgId(),
                command.uuid()
        );

        CommandResultDto result = journalService.executeVoidMutation(
                command.orgId(),
                correlationId,
                RabbitConfig.OP_CAMERA_DELETE,
                requestHash,
                () -> cameraService.delete(command.orgId(), command.uuid())
        );
        resultPublisher.publish(correlationId, result);
    }

    @RabbitListener(queues = "q.worker.${beta2.worker-id}.crud." + RabbitConfig.OP_CAMERA_LIST)
    public void onCameraList(
            CameraListCommandDto command,
            @Header(name = AmqpHeaders.CORRELATION_ID, required = false) String correlationId
    ) {
        support.requireCorrelationId(correlationId, RabbitConfig.OP_CAMERA_LIST);
        if (!support.ensureCommandAndOrgAllowed(
                correlationId, command, command == null ? null : command.orgId(), RabbitConfig.OP_CAMERA_LIST)) {
            return;
        }

        List<CameraDto> cameras;
        try {
            cameras = cameraService.list(command.orgId());
        } catch (RuntimeException exception) {
            support.handleReadFailure(correlationId, RabbitConfig.OP_CAMERA_LIST, command.orgId(), exception);
            return;
        }

        resultPublisher.publishSuccess(correlationId, cameras);
    }
}
