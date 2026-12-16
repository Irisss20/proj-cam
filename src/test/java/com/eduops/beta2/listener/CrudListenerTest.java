package com.eduops.beta2.listener;

import com.eduops.beta2.config.Beta2Properties;
import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.camera.CameraCreateCommandDto;
import com.eduops.beta2.dto.camera.CameraDeleteCommandDto;
import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraListCommandDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
import com.eduops.beta2.dto.camera.CameraUpdateCommandDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.dto.vector.VectorDeleteCommandDto;
import com.eduops.beta2.service.camera.CameraService;
import com.eduops.beta2.service.journal.CrudCommandJournalService;
import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.service.messaging.impl.CommandResultPublisherServiceImpl;
import com.eduops.beta2.service.vector.FaceVectorService;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.MessagePostProcessor;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CrudListenerTest {
    private static final Beta2Properties PROPERTIES = new Beta2Properties(List.of(42L), "7");

    @Test
    void cameraCreateCallsServiceOnceAndRetriesOnlyResultPublicationOnTransientFailure() {
        CameraService cameraService = mock(CameraService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        when(journalService.computeHash(anyString(), any(), any(Object[].class))).thenReturn("h1");
        when(journalService.executeCameraMutation(any(), anyString(), anyString(), anyString(), any(), any()))
                .thenAnswer(inv -> {
                    @SuppressWarnings("unchecked")
                    Supplier<CameraDto> action = inv.getArgument(5);
                    return CommandResultDto.success(action.get());
                });

        RabbitTemplate template = mock(RabbitTemplate.class);
        CommandResultPublisherServiceImpl publisher = new CommandResultPublisherServiceImpl(
                template, Duration.ofMillis(200), 3, Duration.ofMillis(10), 1.0, Duration.ofMillis(10));
        CameraCrudListener listener = new CameraCrudListener(
                cameraService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        CameraDto created = new CameraDto(UUID.randomUUID(), 42L, "rtsp://cam", "101", true);
        when(cameraService.create(eq(42L), any(CameraSaveDto.class))).thenReturn(created);

        AtomicInteger publishCalls = new AtomicInteger();
        doAnswer(invocation -> {
            CorrelationData cd = invocation.getArgument(4);
            if (publishCalls.incrementAndGet() == 1) {
                cd.getFuture().complete(new CorrelationData.Confirm(false, "transient-nack"));
            } else {
                cd.getFuture().complete(new CorrelationData.Confirm(true, null));
            }
            return null;
        }).when(template).convertAndSend(
                eq(RabbitConfig.RESULTS_EXCHANGE),
                eq(RabbitConfig.RESULTS_ROUTING_KEY),
                any(CommandResultDto.class),
                any(MessagePostProcessor.class),
                any(CorrelationData.class));

        listener.onCameraCreate(new CameraCreateCommandDto(42L, "rtsp://cam", "101", "secret", true), "42_1_corr");

        verify(cameraService, times(1)).create(eq(42L), any(CameraSaveDto.class));
        assertEquals(2, publishCalls.get());
    }

    @Test
    void cameraCreateChecksOrganizationActiveAndBlankCorrelationId() {
        CameraService cameraService = mock(CameraService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CameraCrudListener listener = new CameraCrudListener(
                cameraService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        listener.onCameraCreate(new CameraCreateCommandDto(99L, "rtsp://cam", "101", null, true), "99_1_corr");
        verify(publisher).publishError("99_1_corr", "FORBIDDEN_ORGANIZATION",
                "Organization is not assigned to this worker", null);

        listener.onCameraCreate(new CameraCreateCommandDto(42L, "rtsp://cam", "101", null, null), "42_2_corr");
        verify(publisher).publishError("42_2_corr", "INVALID_COMMAND", "active is required",
                Map.of("active", "must not be null"));

        assertThrows(AmqpRejectAndDontRequeueException.class,
                () -> listener.onCameraCreate(new CameraCreateCommandDto(42L, "rtsp://cam", "101", null, true), " "));
        verifyNoInteractions(cameraService, journalService);
    }

    @Test
    void cameraUpdatePublishesJournalResultForSuccessAndError() {
        CameraService cameraService = mock(CameraService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        when(journalService.computeHash(anyString(), any(), any(Object[].class))).thenReturn("h");
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CameraCrudListener listener = new CameraCrudListener(
                cameraService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        UUID missingId = UUID.randomUUID();
        CommandResultDto notFound = CommandResultDto.error("NOT_FOUND", "Camera not found in organization");
        when(journalService.executeCameraMutation(
                eq(42L), eq("corr_upd_404"), eq(RabbitConfig.OP_CAMERA_UPDATE),
                eq("h"), eq("rtsp://cam"), any()))
                .thenReturn(notFound);
        listener.onCameraUpdate(
                new CameraUpdateCommandDto(42L, missingId, "rtsp://cam", "101", null, false), "corr_upd_404");
        verify(publisher).publish("corr_upd_404", notFound);

        UUID existingId = UUID.randomUUID();
        CameraDto updated = new CameraDto(existingId, 42L, "rtsp://new", "102", false);
        when(journalService.executeCameraMutation(
                eq(42L), eq("corr_upd_ok"), eq(RabbitConfig.OP_CAMERA_UPDATE),
                eq("h"), eq("rtsp://new"), any()))
                .thenAnswer(inv -> {
                    @SuppressWarnings("unchecked")
                    Supplier<CameraDto> action = inv.getArgument(5);
                    return CommandResultDto.success(action.get());
                });
        when(cameraService.update(eq(42L), eq(existingId), any(CameraSaveDto.class))).thenReturn(updated);

        listener.onCameraUpdate(
                new CameraUpdateCommandDto(42L, existingId, "rtsp://new", "102", null, false), "corr_upd_ok");

        verify(cameraService).update(42L, existingId, new CameraSaveDto("rtsp://new", "102", null, false));
        verify(publisher).publish("corr_upd_ok", CommandResultDto.success(updated));
    }

    @Test
    void cameraDeletePublishesVoidMutationResult() {
        CameraService cameraService = mock(CameraService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        when(journalService.computeHash(anyString(), any(), any(Object[].class))).thenReturn("h");
        when(journalService.executeVoidMutation(any(), anyString(), anyString(), anyString(), any()))
                .thenAnswer(inv -> {
                    Runnable action = inv.getArgument(4);
                    action.run();
                    return CommandResultDto.success(null);
                });
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CameraCrudListener listener = new CameraCrudListener(
                cameraService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        UUID missingId = UUID.randomUUID();
        when(cameraService.delete(42L, missingId)).thenReturn(false);
        listener.onCameraDelete(new CameraDeleteCommandDto(42L, missingId), "corr_del_absent");

        verify(cameraService).delete(42L, missingId);
        verify(publisher).publish("corr_del_absent", CommandResultDto.success(null));
    }

    @Test
    void cameraListSkipsJournalAndPublishesCameras() {
        CameraService cameraService = mock(CameraService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CameraCrudListener listener = new CameraCrudListener(
                cameraService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        List<CameraDto> list = List.of(new CameraDto(UUID.randomUUID(), 42L, "rtsp://new", "102", false));
        when(cameraService.list(42L)).thenReturn(list);

        listener.onCameraList(new CameraListCommandDto(42L), "corr_list_ok");

        verify(publisher).publishSuccess("corr_list_ok", list);
        verifyNoInteractions(journalService);
    }

    @Test
    void vectorDeleteDeletesAllowedOrganizationAndRejectsForbiddenOrganization() {
        FaceVectorService vectorService = mock(FaceVectorService.class);
        CrudCommandJournalService journalService = mock(CrudCommandJournalService.class);
        when(journalService.computeHash(anyString(), any(), any(Object[].class))).thenReturn("h");
        when(journalService.executeVoidMutation(any(), anyString(), anyString(), anyString(), any()))
                .thenAnswer(inv -> {
                    Runnable action = inv.getArgument(4);
                    action.run();
                    return CommandResultDto.success(null);
                });
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        VectorCrudListener listener = new VectorCrudListener(
                vectorService, journalService, publisher, new CrudCommandSupport(PROPERTIES, publisher));

        when(vectorService.deleteForStudent(42L, 777L)).thenReturn(0L);
        listener.onVectorDelete(new VectorDeleteCommandDto(42L, 777L), "corr_vec_absent");
        verify(vectorService).deleteForStudent(42L, 777L);
        verify(publisher).publish("corr_vec_absent", CommandResultDto.success(null));

        listener.onVectorDelete(new VectorDeleteCommandDto(99L, 777L), "corr_vec_forbidden");
        verify(publisher).publishError("corr_vec_forbidden", "FORBIDDEN_ORGANIZATION",
                "Organization is not assigned to this worker", null);
        verify(vectorService, times(1)).deleteForStudent(any(), any());
    }
}
