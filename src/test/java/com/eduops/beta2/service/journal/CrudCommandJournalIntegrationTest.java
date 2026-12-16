package com.eduops.beta2.service.journal;

import com.eduops.beta2.config.RabbitConfig;
import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.camera.CameraSaveDto;
import com.eduops.beta2.dto.messaging.CommandErrorDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.dto.messaging.CommandResultStatus;
import com.eduops.beta2.service.camera.CameraService;
import com.eduops.beta2.service.journal.impl.CrudCommandJournalServiceImpl;
import com.eduops.beta2.support.TestDatabaseSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageListenerContainer;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.AbstractMessageListenerContainer;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(properties = {
        "beta2.worker-id=" + CrudCommandJournalIntegrationTest.WORKER_ID,
        "beta2.organization-ids=1,2"
})
@ActiveProfiles("test")
@ContextConfiguration(initializers = TestDatabaseSupport.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class CrudCommandJournalIntegrationTest {
    static final String WORKER_ID = "journal-it";
    private static final String RESULTS_QUEUE = "q.test.monolith.results";
    private static final String RESULTS_KEY = "monolith.result";
    private static final JsonMapper JSON = JsonMapper.builder().build();

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private AmqpAdmin amqpAdmin;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @Autowired
    private CrudCommandJournalServiceImpl journalService;

    @Autowired
    private CameraService cameraService;

    @Autowired
    private RabbitListenerEndpointRegistry listenerRegistry;

    @BeforeAll
    void verifyIsolatedTestDatabase() {
        TestDatabaseSupport.requireTestDatabase(jdbcTemplate);
    }

    @BeforeEach
    void resetState() {
        TestDatabaseSupport.requireTestDatabase(jdbcTemplate);
        jdbcTemplate.execute("TRUNCATE TABLE class_room_cameras, vectors, crud_command_journal RESTART IDENTITY");
        bindTestResultsRoute();
        amqpAdmin.purgeQueue(RESULTS_QUEUE, false);
        for (String operation : RabbitConfig.CRUD_OPERATIONS) {
            amqpAdmin.purgeQueue(RabbitConfig.crudQueueName(WORKER_ID, operation), false);
        }
    }

    @AfterAll
    void cleanupTestQueues() {
        amqpAdmin.purgeQueue(RESULTS_QUEUE, false);
        for (String operation : RabbitConfig.CRUD_OPERATIONS) {
            amqpAdmin.deleteQueue(RabbitConfig.crudQueueName(WORKER_ID, operation));
        }
    }

    @Test
    void replaysCreateCommandWithLongCorrelationIdWithoutDuplicate() {
        String longCorrelationId = "1_create_" + "x".repeat(150);
        String url = "rtsp://camuser:campass@10.0.0.10/live";
        String body = cameraSaveJson(1L, null, url, "301", "secret-pwd-1", true);

        JsonNode first = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, longCorrelationId, body);
        JsonNode replay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, longCorrelationId, body);

        String cameraUuid = first.get("payload").get("uuid").asString();
        assertEquals(first, replay);
        assertCameraResponse(replay, cameraUuid, 1L, url, "301", true);
        assertEquals(1L, countRows("class_room_cameras"));
        assertEquals(1L, countRows("crud_command_journal"));
    }

    @Test
    void doesNotRecordCameraListInJournal() {
        createCamera("rtsp://10.0.0.10/list", "301", "secret-pwd");

        JsonNode listResponse = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_LIST, "1_list_" + uuid32(), json(Map.of("orgId", 1L)));

        assertEquals(1, listResponse.get("payload").size());
        assertEquals(0L, jdbcTemplate.queryForObject(
                "SELECT count(*) FROM crud_command_journal WHERE operation = 'camera.list'", Long.class));
    }

    @Test
    void replaysCameraUpdateAndDeleteCommandsWithoutDuplicateMutations() {
        UUID cameraUuid = createCamera("rtsp://10.0.0.10/v1", "301A", "secret-pwd");

        String updateCorrelationId = "1_upd_" + uuid32();
        String updateBody = cameraSaveJson(1L, cameraUuid, "rtsp://10.0.0.10/v2", "301B", null, false);
        JsonNode updateFirst = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_UPDATE, updateCorrelationId, updateBody);
        JsonNode updateReplay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_UPDATE, updateCorrelationId, updateBody);
        assertEquals(updateFirst, updateReplay);
        assertCameraDbState(cameraUuid, "rtsp://10.0.0.10/v2", "301B", null, false);

        String deleteCorrelationId = "1_del_" + uuid32();
        String deleteBody = json(Map.of("orgId", 1L, "uuid", cameraUuid.toString()));
        JsonNode deleteFirst = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_DELETE, deleteCorrelationId, deleteBody);
        JsonNode deleteReplay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_DELETE, deleteCorrelationId, deleteBody);
        assertTrue(deleteFirst.get("payload").isNull());
        assertTrue(deleteReplay.get("payload").isNull());
        assertEquals(0L, countRows("class_room_cameras"));
        assertEquals(3L, countRows("crud_command_journal"));
    }

    @Test
    void replaysVectorDeleteCommandWithoutErrorOnMissingVector() {
        jdbcTemplate.update(
                "INSERT INTO vectors (student_id, org_id, model_version, vectors) "
                        + "VALUES (701, 1, 'v1', ARRAY[0.1::real, 0.2::real, 0.3::real])");

        String correlationId = "1_vec_" + uuid32();
        String body = json(Map.of("orgId", 1L, "studentId", 701L));

        JsonNode first = sendAndExpectSuccess(RabbitConfig.OP_VECTOR_DELETE, correlationId, body);
        JsonNode replay = sendAndExpectSuccess(RabbitConfig.OP_VECTOR_DELETE, correlationId, body);

        assertTrue(first.get("payload").isNull());
        assertTrue(replay.get("payload").isNull());
        assertEquals(0L, countRows("vectors"));
        assertEquals(1L, countRows("crud_command_journal"));
    }

    @Test
    void replaysNotFoundErrorOnRepeatedMissingCameraUpdate() {
        String correlationId = "1_nf_" + uuid32();
        String body = cameraSaveJson(1L, UUID.randomUUID(), "rtsp://10.0.0.10/nf", "301", null, true);

        JsonNode first = sendCommandAndReceiveResult(RabbitConfig.OP_CAMERA_UPDATE, correlationId, body);
        JsonNode replay = sendCommandAndReceiveResult(RabbitConfig.OP_CAMERA_UPDATE, correlationId, body);

        assertErrorCode(first, "NOT_FOUND");
        assertErrorCode(replay, "NOT_FOUND");
        assertEquals(1L, countRows("crud_command_journal"));
    }

    @Test
    void storesSixtyFourCharHashAndSevenDayTtlWithoutSecretsOrUrlInJournal() {
        UUID cameraUuid = createCamera("rtsp://camuser:campass@10.0.0.10/live", "301", "secret-pwd-1");

        sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_UPDATE,
                "1_sec_upd_" + uuid32(),
                cameraSaveJson(1L, cameraUuid, "rtsp://10.0.0.10/v2", "301B", "sec-upd", false));
        sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_DELETE,
                "1_sec_del_" + uuid32(),
                json(Map.of("orgId", 1L, "uuid", cameraUuid.toString())));
        sendCommandAndReceiveResult(
                RabbitConfig.OP_CAMERA_UPDATE,
                "1_sec_nf_" + uuid32(),
                cameraSaveJson(1L, UUID.randomUUID(), "rtsp://10.0.0.10/nf", "301", "sec-nf", true));

        List<Map<String, Object>> journalRows = jdbcTemplate.queryForList(
                "SELECT request_hash, COALESCE(result_payload::text, '') AS payload, "
                        + "EXTRACT(EPOCH FROM (expires_at - created_at)) AS ttl_sec "
                        + "FROM crud_command_journal");
        assertEquals(4, journalRows.size());
        for (Map<String, Object> row : journalRows) {
            assertEquals(64, ((String) row.get("request_hash")).trim().length());
            String payload = ((String) row.get("payload")).toLowerCase();
            assertFalse(payload.contains("password"));
            assertFalse(payload.contains("secret-pwd-1"));
            assertFalse(payload.contains("campass"));
            assertFalse(payload.contains("sec-"));
            assertFalse(payload.contains("rtsp://"));
            assertFalse(payload.contains("\"url\""));
            double ttlSec = ((Number) row.get("ttl_sec")).doubleValue();
            assertTrue(Math.abs(ttlSec - 7 * 86400.0) < 5.0);
        }
    }

    @Test
    void purgesExpiredJournalEntriesWhileKeepingActiveEntries() {
        createCamera("rtsp://10.0.0.10/active", "101", "pwd");

        jdbcTemplate.update(
                "INSERT INTO crud_command_journal "
                        + "(org_id, correlation_id, operation, request_hash, result_status, result_payload, created_at, expires_at) "
                        + "VALUES (1, 'expired-it-key', 'camera.delete', repeat('b', 64), 'SUCCESS', NULL, "
                        + "now() - interval '8 days', now() - interval '1 day')");

        assertEquals(2L, countRows("crud_command_journal"));
        journalService.purgeExpiredEntries();
        assertEquals(1L, countRows("crud_command_journal"));
    }

    @Test
    void replaysInitialCreateResponseAfterSubsequentUpdate() {
        String createCorrelationId = "1_s1_create_" + uuid32();
        String createBody = cameraSaveJson(1L, null, "rtsp://10.0.1.1/create1", "101A", "sec-create-1", true);
        JsonNode createInitial = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, createCorrelationId, createBody);
        String cameraUuid = createInitial.get("payload").get("uuid").asString();
        assertFalse(createInitial.get("payload").has("password"));

        JsonNode updateResult = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_UPDATE,
                "1_s1_upd_" + uuid32(),
                cameraSaveJson(1L, UUID.fromString(cameraUuid), "rtsp://10.0.1.1/upd1", "101B", "sec-upd-1", false));
        assertEquals("rtsp://10.0.1.1/upd1", updateResult.get("payload").get("url").asString());

        JsonNode createReplay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, createCorrelationId, createBody);
        assertEquals(createInitial, createReplay);
        assertCameraResponse(createReplay, cameraUuid, 1L, "rtsp://10.0.1.1/create1", "101A", true);
        assertEquals(1L, countRows("class_room_cameras"));
        assertCameraDbState(UUID.fromString(cameraUuid), "rtsp://10.0.1.1/upd1", "101B", "sec-upd-1", false);
    }

    @Test
    void replaysInitialCreateResponseAfterSubsequentDelete() {
        String createCorrelationId = "1_s2_create_" + uuid32();
        String createBody = cameraSaveJson(1L, null, "rtsp://10.0.1.2/create2", "202A", "sec-create-2", true);
        JsonNode createInitial = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, createCorrelationId, createBody);
        String cameraUuid = createInitial.get("payload").get("uuid").asString();
        assertEquals(1L, countRows("class_room_cameras"));

        JsonNode deleteResult = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_DELETE,
                "1_s2_del_" + uuid32(),
                json(Map.of("orgId", 1L, "uuid", cameraUuid)));
        assertTrue(deleteResult.get("payload").isNull());
        assertEquals(0L, countRows("class_room_cameras"));

        JsonNode createReplay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, createCorrelationId, createBody);
        assertEquals(createInitial, createReplay);
        assertCameraResponse(createReplay, cameraUuid, 1L, "rtsp://10.0.1.2/create2", "202A", true);
        assertEquals(0L, jdbcTemplate.queryForObject(
                "SELECT count(*) FROM class_room_cameras WHERE uuid = ?", Long.class, UUID.fromString(cameraUuid)));
        assertEquals(0L, countRows("class_room_cameras"));
    }

    @Test
    void replaysInitialUpdateResponseAfterSecondUpdate() {
        UUID cameraUuid = createCamera("rtsp://10.0.1.3/init3", "303A", "sec-init-3");

        String firstUpdateCorrelationId = "1_s3_upd1_" + uuid32();
        String firstUpdateBody = cameraSaveJson(1L, cameraUuid, "rtsp://10.0.1.3/upd3_1", "303B", "sec-upd-31", false);
        JsonNode firstUpdateInitial = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_UPDATE, firstUpdateCorrelationId, firstUpdateBody);

        JsonNode secondUpdate = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_UPDATE,
                "1_s3_upd2_" + uuid32(),
                cameraSaveJson(1L, cameraUuid, "rtsp://10.0.1.3/upd3_2", "303C", null, true));
        assertEquals("rtsp://10.0.1.3/upd3_2", secondUpdate.get("payload").get("url").asString());

        JsonNode firstUpdateReplay = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_UPDATE, firstUpdateCorrelationId, firstUpdateBody);
        assertEquals(firstUpdateInitial, firstUpdateReplay);
        assertCameraResponse(
                firstUpdateReplay, cameraUuid.toString(), 1L, "rtsp://10.0.1.3/upd3_1", "303B", false);
        assertEquals(1L, countRows("class_room_cameras"));
        assertCameraDbState(cameraUuid, "rtsp://10.0.1.3/upd3_2", "303C", null, true);
    }

    @Test
    void rejectsIdempotencyConflictWhenPasswordUrlOrOperationDiffers() {
        String correlationId = "1_conflict_" + uuid32();
        JsonNode first = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_CREATE,
                correlationId,
                cameraSaveJson(1L, null, "rtsp://10.0.0.10/cam", "101", "pass-a", true));
        String cameraId = first.get("payload").get("uuid").asString();

        JsonNode conflictPassword = sendCommandAndReceiveResult(
                RabbitConfig.OP_CAMERA_CREATE,
                correlationId,
                cameraSaveJson(1L, null, "rtsp://10.0.0.10/cam", "101", "pass-b", true));
        assertErrorCode(conflictPassword, "IDEMPOTENCY_CONFLICT");

        JsonNode conflictUrl = sendCommandAndReceiveResult(
                RabbitConfig.OP_CAMERA_CREATE,
                correlationId,
                cameraSaveJson(1L, null, "rtsp://10.0.0.99/cam", "101", "pass-a", true));
        assertErrorCode(conflictUrl, "IDEMPOTENCY_CONFLICT");

        JsonNode conflictOperation = sendCommandAndReceiveResult(
                RabbitConfig.OP_CAMERA_DELETE,
                correlationId,
                json(Map.of("orgId", 1L, "uuid", cameraId)));
        assertErrorCode(conflictOperation, "IDEMPOTENCY_CONFLICT");

        assertEquals(1L, countRows("class_room_cameras"));
    }

    @Test
    void rollsBackAndReplaysInvalidCommandOnBusinessConstraintViolation() {
        String blankUrlCorrelationId = "1_badurl_" + uuid32();
        String blankUrlBody = cameraSaveJson(1L, null, "", "101", "p", true);
        JsonNode blankFirst = sendCommandAndReceiveResult(RabbitConfig.OP_CAMERA_CREATE, blankUrlCorrelationId, blankUrlBody);
        JsonNode blankReplay = sendCommandAndReceiveResult(RabbitConfig.OP_CAMERA_CREATE, blankUrlCorrelationId, blankUrlBody);

        assertErrorCode(blankFirst, "INVALID_COMMAND");
        assertErrorCode(blankReplay, "INVALID_COMMAND");
        assertEquals(0L, countRows("class_room_cameras"));
        assertEquals(1L, countRows("crud_command_journal"));

        String tooLongUrlBody = cameraSaveJson(1L, null, "rtsp://" + "a".repeat(260), "101", "p", true);
        JsonNode tooLongResponse = sendCommandAndReceiveResult(
                RabbitConfig.OP_CAMERA_CREATE, "1_longurl_" + uuid32(), tooLongUrlBody);
        assertErrorCode(tooLongResponse, "INVALID_COMMAND");
        assertEquals(0L, countRows("class_room_cameras"));
    }

    @Test
    void doesNotMaskJournalErrorsOrInternalSqlStateAsInvalidCommand() {
        // Ошибка вставки самого журнала (operation > 64 символов) не должна маскироваться под INVALID_COMMAND
        String badJournalCorrelationId = "1_internal_j_" + uuid32();
        String overlongOperation = "op_" + "x".repeat(70);
        String hash = journalService.computeHash(overlongOperation, 1L, "rtsp://10.0.0.1/cam");
        assertThrows(DataIntegrityViolationException.class, () -> journalService.executeVoidMutation(
                1L,
                badJournalCorrelationId,
                overlongOperation,
                hash,
                () -> cameraService.create(1L, new CameraSaveDto("rtsp://10.0.0.1/cam", "101", "p", true))));
        assertEquals(0L, countRows("class_room_cameras"));
        assertEquals(0L, jdbcTemplate.queryForObject(
                "SELECT count(*) FROM crud_command_journal WHERE correlation_id = ?", Long.class, badJournalCorrelationId));

        // Внутренняя SQL-ошибка класса 22xxx (22003 numeric_value_out_of_range) не должна превращаться в INVALID_COMMAND
        String internalSqlCorrelationId = "1_internal_22_" + uuid32();
        String hash22 = journalService.computeHash(RabbitConfig.OP_CAMERA_DELETE, 1L, "x");
        DataIntegrityViolationException thrown = assertThrows(
                DataIntegrityViolationException.class,
                () -> journalService.executeVoidMutation(
                        1L,
                        internalSqlCorrelationId,
                        RabbitConfig.OP_CAMERA_DELETE,
                        hash22,
                        () -> {
                            throw new DataIntegrityViolationException(
                                    "internal sql state", new SQLException("numeric overflow", "22003"));
                        }));
        SQLException sqlException = assertInstanceOf(SQLException.class, thrown.getCause());
        assertEquals("22003", sqlException.getSQLState());
        assertEquals(0L, jdbcTemplate.queryForObject(
                "SELECT count(*) FROM crud_command_journal WHERE correlation_id = ?", Long.class, internalSqlCorrelationId));
    }

    @Test
    void isolatesJournalEntriesAndCamerasAcrossOrganizationsWithSameCorrelationId() {
        String sharedCorrelationId = "shared_corr_" + uuid32();
        String org1Url = "rtsp://10.0.10.1/cam1";
        String org2Url = "rtsp://10.0.10.2/cam2";
        String org1Body = cameraSaveJson(1L, null, org1Url, "101", "pwd-org-1", true);
        String org2Body = cameraSaveJson(2L, null, org2Url, "202", "pwd-org-2", true);

        JsonNode org1First = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, sharedCorrelationId, org1Body);
        JsonNode org2First = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, sharedCorrelationId, org2Body);
        JsonNode org1Replay = sendAndExpectSuccess(RabbitConfig.OP_CAMERA_CREATE, sharedCorrelationId, org1Body);

        String org1Uuid = org1First.get("payload").get("uuid").asString();
        String org2Uuid = org2First.get("payload").get("uuid").asString();
        assertNotEquals(org1Uuid, org2Uuid);
        assertEquals(org1First, org1Replay);
        assertCameraResponse(org1Replay, org1Uuid, 1L, org1Url, "101", true);
        assertCameraResponse(org2First, org2Uuid, 2L, org2Url, "202", true);
        assertEquals(2L, countRows("class_room_cameras"));
        assertEquals(2L, countRows("crud_command_journal"));
    }

    @Test
    void returnsSameWinnerForConcurrentDuplicateCreates() throws Exception {
        String correlationId = "1_conc_ok_" + uuid32();
        String requestHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_CREATE, 1L, "rtsp://10.0.0.21/c1", "401", "pw", true);
        CyclicBarrier barrier = new CyclicBarrier(2);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<CommandResultDto> f1 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return journalService.executeCameraMutation(
                        1L, correlationId, RabbitConfig.OP_CAMERA_CREATE, requestHash, "rtsp://10.0.0.21/c1",
                        () -> cameraService.create(1L, new CameraSaveDto("rtsp://10.0.0.21/c1", "401", "pw", true)));
            });
            Future<CommandResultDto> f2 = pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return journalService.executeCameraMutation(
                        1L, correlationId, RabbitConfig.OP_CAMERA_CREATE, requestHash, "rtsp://10.0.0.21/c1",
                        () -> cameraService.create(1L, new CameraSaveDto("rtsp://10.0.0.21/c1", "401", "pw", true)));
            });
            CommandResultDto r1 = f1.get(10, TimeUnit.SECONDS);
            CommandResultDto r2 = f2.get(10, TimeUnit.SECONDS);

            assertEquals(CommandResultStatus.SUCCESS, r1.status());
            assertEquals(CommandResultStatus.SUCCESS, r2.status());
            assertEquals(((CameraDto) r1.payload()).uuid(), ((CameraDto) r2.payload()).uuid());
            assertEquals(1L, countRows("class_room_cameras"));
            assertEquals(1L, countRows("crud_command_journal"));
        }
    }

    @Test
    void readsSuccessWinnerWhenConcurrentErrorLosesJournalRace() throws Exception {
        String correlationId = "1_conc_w_ok_" + uuid32();
        String winHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_CREATE, 1L, "rtsp://10.0.0.22/ok", "402", "pw", true);
        String loseHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_CREATE, 1L, "", "402", "pw", true);
        CountDownLatch errorStarted = new CountDownLatch(1);
        CountDownLatch winnerCommitted = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<CommandResultDto> loserFuture = pool.submit(() -> journalService.executeCameraMutation(
                    1L, correlationId, RabbitConfig.OP_CAMERA_CREATE, loseHash, "",
                    () -> {
                        errorStarted.countDown();
                        awaitLatch(winnerCommitted);
                        return cameraService.create(1L, new CameraSaveDto("", "402", "pw", true));
                    }));
            assertTrue(errorStarted.await(5, TimeUnit.SECONDS));

            CommandResultDto winner = journalService.executeCameraMutation(
                    1L, correlationId, RabbitConfig.OP_CAMERA_CREATE, winHash, "rtsp://10.0.0.22/ok",
                    () -> cameraService.create(1L, new CameraSaveDto("rtsp://10.0.0.22/ok", "402", "pw", true)));
            winnerCommitted.countDown();
            CommandResultDto loser = loserFuture.get(10, TimeUnit.SECONDS);

            assertEquals(CommandResultStatus.SUCCESS, winner.status());
            assertEquals(CommandResultStatus.ERROR, loser.status());
            assertEquals("IDEMPOTENCY_CONFLICT", ((CommandErrorDto) loser.payload()).code());
            assertEquals(1L, countRows("class_room_cameras"));
        }
    }

    @Test
    void rollsBackLateCreateWhenConcurrentErrorCommitsFirst() throws Exception {
        String correlationId = "1_conc_w_err_" + uuid32();
        UUID missingId = UUID.randomUUID();
        String winErrorHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_UPDATE, 1L, missingId, "rtsp://x", "403", null, true);
        String loseCreateHash = journalService.computeHash(
                RabbitConfig.OP_CAMERA_CREATE, 1L, "rtsp://10.0.0.23/late", "403", "pw", true);
        CountDownLatch lateCreated = new CountDownLatch(1);
        CountDownLatch errorCommitted = new CountDownLatch(1);

        try (ExecutorService pool = Executors.newFixedThreadPool(2)) {
            Future<CommandResultDto> loserFuture = pool.submit(() -> journalService.executeCameraMutation(
                    1L, correlationId, RabbitConfig.OP_CAMERA_CREATE, loseCreateHash, "rtsp://10.0.0.23/late",
                    () -> {
                        CameraDto created = cameraService.create(
                                1L, new CameraSaveDto("rtsp://10.0.0.23/late", "403", "pw", true));
                        lateCreated.countDown();
                        awaitLatch(errorCommitted);
                        return created;
                    }));
            assertTrue(lateCreated.await(5, TimeUnit.SECONDS));

            CommandResultDto winner = journalService.executeCameraMutation(
                    1L, correlationId, RabbitConfig.OP_CAMERA_UPDATE, winErrorHash, "rtsp://x",
                    () -> cameraService.update(1L, missingId, new CameraSaveDto("rtsp://x", "403", null, true)));
            errorCommitted.countDown();
            CommandResultDto loser = loserFuture.get(10, TimeUnit.SECONDS);

            assertEquals(CommandResultStatus.ERROR, winner.status());
            assertEquals("NOT_FOUND", ((CommandErrorDto) winner.payload()).code());
            assertEquals("IDEMPOTENCY_CONFLICT", ((CommandErrorDto) loser.payload()).code());
            assertEquals(0L, countRows("class_room_cameras"));
        }
    }

    @Test
    void requeuesOnMissingResultsRouteAndReplaysFromJournalWithoutDuplicate() throws Exception {
        String correlationId = "1_unroute_" + uuid32();
        String body = cameraSaveJson(1L, null, "rtsp://10.0.0.30/unroute", "501", "p", true);
        String createQueue = RabbitConfig.crudQueueName(WORKER_ID, RabbitConfig.OP_CAMERA_CREATE);
        MessageListenerContainer createListener = findListenerContainer(createQueue);

        amqpAdmin.removeBinding(BindingBuilder.bind(QueueBuilder.durable(RESULTS_QUEUE).build())
                .to(new DirectExchange(RabbitConfig.RESULTS_EXCHANGE, true, false))
                .with(RESULTS_KEY));
        try {
            sendCommand(RabbitConfig.OP_CAMERA_CREATE, correlationId, body);
            awaitJournalCount(1L);
            assertEquals(1L, countRows("class_room_cameras"));

            // Остановка контейнера ждёт завершения активных попыток публикации и возврата команды с requeue=true
            createListener.stop();

            try (Connection connection = rabbitTemplate.getConnectionFactory().createConnection();
                 Channel channel = connection.createChannel(false)) {
                GetResponse queued = channel.basicGet(createQueue, false);
                assertNotNull(queued, "Command must remain requeued after failed publish");
                try {
                    assertEquals(correlationId, queued.getProps().getCorrelationId());
                    assertTrue(queued.getEnvelope().isRedeliver(), "Requeued command must have AMQP redelivered=true");
                } finally {
                    channel.basicNack(queued.getEnvelope().getDeliveryTag(), false, true);
                }
            }
            assertNull(rabbitTemplate.receive(RESULTS_QUEUE));

            bindTestResultsRoute();
            createListener.start();

            Message resultMsg = rabbitTemplate.receive(RESULTS_QUEUE, 10_000);
            assertNotNull(resultMsg, "Expected SUCCESS result after restoring route");
            assertEquals(correlationId, resultMsg.getMessageProperties().getCorrelationId());
            JsonNode resultJson = JSON.readTree(new String(resultMsg.getBody(), StandardCharsets.UTF_8));
            assertEquals("SUCCESS", resultJson.get("status").asString());
            assertEquals(1L, countRows("class_room_cameras"));
            assertEquals(1L, countRows("crud_command_journal"));
        } finally {
            bindTestResultsRoute();
            if (!createListener.isRunning()) {
                createListener.start();
            }
        }
    }

    private MessageListenerContainer findListenerContainer(String queueName) {
        for (MessageListenerContainer container : listenerRegistry.getListenerContainers()) {
            if (container instanceof AbstractMessageListenerContainer abstractContainer
                    && Arrays.asList(abstractContainer.getQueueNames()).contains(queueName)) {
                return container;
            }
        }
        throw new IllegalStateException("Listener container not found for queue " + queueName);
    }

    private void bindTestResultsRoute() {
        DirectExchange exchange = new DirectExchange(RabbitConfig.RESULTS_EXCHANGE, true, false);
        Queue queue = QueueBuilder.durable(RESULTS_QUEUE).build();
        Binding binding = BindingBuilder.bind(queue).to(exchange).with(RESULTS_KEY);
        amqpAdmin.declareExchange(exchange);
        amqpAdmin.declareQueue(queue);
        amqpAdmin.declareBinding(binding);
    }

    private void sendCommand(String operation, String correlationId, String body) {
        MessageProperties props = new MessageProperties();
        props.setContentType(MessageProperties.CONTENT_TYPE_JSON);
        props.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
        props.setCorrelationId(correlationId);
        rabbitTemplate.send(
                RabbitConfig.COMMANDS_EXCHANGE,
                RabbitConfig.crudRoutingKey(WORKER_ID, operation),
                new Message(body.getBytes(StandardCharsets.UTF_8), props));
    }

    private JsonNode sendCommandAndReceiveResult(String operation, String correlationId, String body) {
        sendCommand(operation, correlationId, body);
        Message result = rabbitTemplate.receive(RESULTS_QUEUE, 10_000);
        assertNotNull(result, "Timed out waiting result for operation=" + operation);
        assertEquals(correlationId, result.getMessageProperties().getCorrelationId());
        return JSON.readTree(new String(result.getBody(), StandardCharsets.UTF_8));
    }

    private UUID createCamera(String url, String roomNumber, String password) {
        JsonNode created = sendAndExpectSuccess(
                RabbitConfig.OP_CAMERA_CREATE,
                "1_create_" + uuid32(),
                cameraSaveJson(1L, null, url, roomNumber, password, true));
        return UUID.fromString(created.get("payload").get("uuid").asString());
    }

    private JsonNode sendAndExpectSuccess(String operation, String correlationId, String body) {
        JsonNode response = sendCommandAndReceiveResult(operation, correlationId, body);
        assertEquals("SUCCESS", response.get("status").asString());
        return response;
    }

    private static void assertErrorCode(JsonNode response, String expectedCode) {
        assertEquals("ERROR", response.get("status").asString());
        assertEquals(expectedCode, response.get("payload").get("code").asString());
    }

    private static void assertCameraResponse(
            JsonNode response,
            String expectedUuid,
            long expectedOrgId,
            String expectedUrl,
            String expectedRoom,
            boolean expectedActive
    ) {
        assertEquals("SUCCESS", response.get("status").asString());
        JsonNode payload = response.get("payload");
        assertEquals(expectedUuid, payload.get("uuid").asString());
        assertEquals(expectedOrgId, payload.get("orgId").asLong());
        assertEquals(expectedUrl, payload.get("url").asString());
        assertEquals(expectedRoom, payload.get("roomNumber").asString());
        assertEquals(expectedActive, payload.get("active").asBoolean());
        assertFalse(payload.has("password"));
    }

    private void assertCameraDbState(
            UUID cameraUuid,
            String expectedUrl,
            String expectedRoom,
            String expectedPassword,
            boolean expectedActive
    ) {
        Map<String, Object> row = jdbcTemplate.queryForMap(
                "SELECT url, room_number, password, is_active FROM class_room_cameras WHERE uuid = ?",
                cameraUuid);
        assertEquals(expectedUrl, row.get("url"));
        assertEquals(expectedRoom, row.get("room_number"));
        assertEquals(expectedPassword, row.get("password"));
        assertEquals(expectedActive, row.get("is_active"));
    }

    private static String cameraSaveJson(
            long orgId,
            UUID uuid,
            String url,
            String roomNumber,
            String password,
            boolean active
    ) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("orgId", orgId);
        if (uuid != null) {
            payload.put("uuid", uuid.toString());
        }
        payload.put("url", url);
        payload.put("roomNumber", roomNumber);
        payload.put("password", password);
        payload.put("active", active);
        return json(payload);
    }

    private static String json(Map<String, Object> body) {
        return JSON.writeValueAsString(body);
    }

    private long countRows(String table) {
        Long count = jdbcTemplate.queryForObject("SELECT count(*) FROM " + table, Long.class);
        return count == null ? 0L : count;
    }

    private void awaitJournalCount(long expectedCount) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (countRows("crud_command_journal") == expectedCount) {
                return;
            }
            Thread.sleep(25);
        }
        assertEquals(expectedCount, countRows("crud_command_journal"), "Timed out waiting for journal entry");
    }

    private static void awaitLatch(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timed out waiting on test latch");
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(exception);
        }
    }

    private static String uuid32() {
        return UUID.randomUUID().toString().replace("-", "");
    }
}
