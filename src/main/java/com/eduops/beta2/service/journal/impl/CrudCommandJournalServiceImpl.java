package com.eduops.beta2.service.journal.impl;

import com.eduops.beta2.dto.camera.CameraDto;
import com.eduops.beta2.dto.messaging.CommandErrorDto;
import com.eduops.beta2.dto.messaging.CommandResultDto;
import com.eduops.beta2.dto.messaging.CommandResultStatus;
import com.eduops.beta2.entity.CrudCommandJournalEntity;
import com.eduops.beta2.repository.CrudCommandJournalRepository;
import com.eduops.beta2.service.journal.CrudCommandJournalService;
import com.eduops.beta2.support.InfrastructureExceptionClassifier;
import jakarta.persistence.EntityManager;
import lombok.extern.slf4j.Slf4j;
import org.hibernate.JDBCException;
import org.hibernate.exception.ConstraintViolationException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import javax.crypto.Mac;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

@Service
@Slf4j
public class CrudCommandJournalServiceImpl implements CrudCommandJournalService {
    private static final String UNIQUE_CONSTRAINT_NAME = "crud_command_journal_org_corr_unique";
    private static final String JOURNAL_TABLE = "crud_command_journal";
    private static final Set<String> BUSINESS_TABLES = Set.of("class_room_cameras", "vectors");
    private static final Set<String> PERMANENT_BUSINESS_SQL_STATES = Set.of("22001", "23502", "23503", "23505", "23514");
    private static final String HMAC_ALGORITHM = "HmacSHA256";
    private static final int CLEANUP_BATCH_SIZE = 500;

    private final CrudCommandJournalRepository journalRepository;
    private final EntityManager entityManager;
    private final TransactionTemplate writeTxTemplate;
    private final TransactionTemplate requiresNewTxTemplate;
    private final TransactionTemplate readTxTemplate;
    private final SecretKeySpec hmacKey;
    private final Duration retention;
    private final JsonMapper jsonMapper;

    public CrudCommandJournalServiceImpl(
            CrudCommandJournalRepository journalRepository,
            EntityManager entityManager,
            PlatformTransactionManager transactionManager,
            @Value("${beta2.command-journal.hmac-secret}") String hmacSecret,
            @Value("${beta2.command-journal.retention:7d}") Duration retention
    ) {
        if (hmacSecret == null || hmacSecret.isBlank()) {
            throw new IllegalArgumentException("BETA2_COMMAND_JOURNAL_HMAC_SECRET must not be blank");
        }
        if (retention == null || retention.isNegative() || retention.isZero()) {
            throw new IllegalArgumentException("beta2.command-journal.retention must be positive");
        }
        this.journalRepository = journalRepository;
        this.entityManager = entityManager;
        this.writeTxTemplate = new TransactionTemplate(transactionManager);
        this.requiresNewTxTemplate = new TransactionTemplate(transactionManager);
        this.requiresNewTxTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readTxTemplate = new TransactionTemplate(transactionManager);
        this.readTxTemplate.setPropagationBehavior(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        this.readTxTemplate.setReadOnly(true);
        this.hmacKey = new SecretKeySpec(hmacSecret.getBytes(StandardCharsets.UTF_8), HMAC_ALGORITHM);
        this.retention = retention;
        this.jsonMapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
    }

    @Override
    public CommandResultDto executeCameraMutation(
            Long orgId,
            String correlationId,
            String operation,
            String requestHash,
            String originalUrl,
            Supplier<CameraDto> action
    ) {
        JournalRequest request = new JournalRequest(orgId, correlationId, operation, requestHash, originalUrl);
        return executeInternal(request, action, null);
    }

    @Override
    public CommandResultDto executeVoidMutation(
            Long orgId,
            String correlationId,
            String operation,
            String requestHash,
            Runnable action
    ) {
        JournalRequest request = new JournalRequest(orgId, correlationId, operation, requestHash, null);
        return executeInternal(request, null, action);
    }

    @Override
    public String computeHash(String operation, Long orgId, Object... fields) {
        try {
            Mac mac = Mac.getInstance(HMAC_ALGORITHM);
            mac.init(hmacKey);
            feedField(mac, operation);
            feedField(mac, orgId == null ? null : orgId.toString());
            if (fields != null) {
                for (Object field : fields) {
                    feedField(mac, field == null ? null : field.toString());
                }
            }
            return HexFormat.of().formatHex(mac.doFinal());
        } catch (NoSuchAlgorithmException | InvalidKeyException exception) {
            throw new IllegalStateException("Failed to compute HMAC-SHA256 request hash", exception);
        }
    }

    @Scheduled(fixedDelayString = "${beta2.command-journal.cleanup-interval:1h}")
    public void purgeExpiredEntries() {
        int deletedTotal = 0;
        int deleted;
        do {
            deleted = journalRepository.deleteExpiredBatch(Instant.now(), CLEANUP_BATCH_SIZE);
            deletedTotal += deleted;
        } while (deleted == CLEANUP_BATCH_SIZE);
        if (deletedTotal > 0) {
            log.info("[CommandJournal] Purged expired entries count={}", deletedTotal);
        }
    }

    private CommandResultDto executeInternal(
            JournalRequest request,
            Supplier<CameraDto> cameraAction,
            Runnable voidAction
    ) {
        Optional<CommandResultDto> existing = findExistingResult(request);
        if (existing.isPresent()) {
            log.info("[CommandJournal] Replaying stored result operation={} correlationId={} orgId={}",
                    request.operation(), request.correlationId(), request.orgId());
            return existing.get();
        }

        AtomicBoolean writingJournal = new AtomicBoolean(false);
        try {
            return writeTxTemplate.execute(status -> {
                CameraDto camera = null;
                String safePayloadJson = null;
                if (cameraAction != null) {
                    camera = cameraAction.get();
                    // URL камеры и пароль намеренно не сохраняются в журнале.
                    CameraJournalRef cameraRef = camera == null
                            ? null
                            : new CameraJournalRef(camera.uuid(), camera.orgId(), camera.roomNumber(), camera.active());
                    safePayloadJson = toJson(cameraRef, "camera journal reference");
                } else {
                    voidAction.run();
                }

                // Сбрасываем изменения бизнес-таблиц до вставки в журнал,
                // чтобы ошибки ограничений class_room_cameras отделились от конфликта ключа журнала.
                entityManager.flush();

                writingJournal.set(true);
                CrudCommandJournalEntity entry = newEntry(request, CommandResultStatus.SUCCESS, safePayloadJson);
                journalRepository.saveAndFlush(entry);
                return CommandResultDto.success(camera);
            });
        } catch (RuntimeException exception) {
            return handleWriteFailure(request, writingJournal.get(), exception);
        }
    }

    private Optional<CommandResultDto> findExistingResult(JournalRequest request) {
        return readTxTemplate.execute(status ->
                journalRepository.findByOrgIdAndCorrelationId(request.orgId(), request.correlationId())
                        .map(entry -> toReplayResult(entry, request)));
    }

    private CommandResultDto handleWriteFailure(
            JournalRequest request,
            boolean writingJournal,
            RuntimeException exception
    ) {
        if (isJournalUniqueConflict(exception)) {
            log.info("[CommandJournal] Concurrent key conflict on SUCCESS; reading winner operation={} correlationId={} orgId={}",
                    request.operation(), request.correlationId(), request.orgId());
            return readWinnerResult(request);
        }

        if (InfrastructureExceptionClassifier.isTransient(exception)) {
            log.warn("[CommandJournal] Transient infrastructure error operation={} correlationId={} orgId={}; will requeue",
                    request.operation(), request.correlationId(), request.orgId(), exception);
            throw exception;
        }

        if (writingJournal) {
            log.error("[CommandJournal] Internal journal persistence failure operation={} correlationId={} orgId={}",
                    request.operation(), request.correlationId(), request.orgId(), exception);
            throw exception;
        }

        CommandErrorDto domainError = toPermanentDomainError(exception);
        if (domainError != null) {
            log.warn("[CommandJournal] Permanent command failure operation={} correlationId={} orgId={} code={}",
                    request.operation(), request.correlationId(), request.orgId(), domainError.code());
            return persistErrorOrReadWinner(request, domainError);
        }

        throw exception;
    }

    private CommandResultDto persistErrorOrReadWinner(JournalRequest request, CommandErrorDto domainError) {
        String errorJson = toJson(domainError, "error journal payload");
        try {
            return requiresNewTxTemplate.execute(status -> {
                CrudCommandJournalEntity entry = newEntry(request, CommandResultStatus.ERROR, errorJson);
                journalRepository.saveAndFlush(entry);
                return new CommandResultDto(CommandResultStatus.ERROR, domainError);
            });
        } catch (RuntimeException exception) {
            if (isJournalUniqueConflict(exception)) {
                log.info("[CommandJournal] Concurrent key conflict while saving ERROR; reading winner operation={} correlationId={} orgId={}",
                        request.operation(), request.correlationId(), request.orgId());
                return readWinnerResult(request);
            }
            throw exception;
        }
    }

    private CommandResultDto readWinnerResult(JournalRequest request) {
        return findExistingResult(request)
                .orElseThrow(() -> new IllegalStateException(
                        "Winner entry disappeared after journal unique conflict for correlationId="
                                + request.correlationId()));
    }

    private CommandResultDto toReplayResult(CrudCommandJournalEntity entry, JournalRequest request) {
        if (!request.operation().equals(entry.getOperation())
                || !request.requestHash().equals(entry.getRequestHash())) {
            log.warn("[CommandJournal] Idempotency conflict orgId={} correlationId={} storedOp={} incomingOp={}",
                    entry.getOrgId(), entry.getCorrelationId(), entry.getOperation(), request.operation());
            return CommandResultDto.error(
                    "IDEMPOTENCY_CONFLICT",
                    "correlationId already used for different command data",
                    null
            );
        }

        if (entry.getResultStatus() == CommandResultStatus.ERROR) {
            CommandErrorDto error = fromJson(entry.getResultPayload(), CommandErrorDto.class, "error journal payload");
            if (error == null) {
                error = new CommandErrorDto("INTERNAL_ERROR", "Stored error payload missing", null);
            }
            return new CommandResultDto(CommandResultStatus.ERROR, error);
        }

        if (entry.getResultPayload() == null) {
            return CommandResultDto.success(null);
        }

        CameraJournalRef ref = fromJson(entry.getResultPayload(), CameraJournalRef.class, "camera journal reference");
        // URL исходной команды гарантированно проверен через HMAC-SHA256 (operation + requestHash)
        // и не преобразуется при сохранении камеры, поэтому восстановление не требует запроса к БД камер.
        CameraDto camera = new CameraDto(ref.uuid(), ref.orgId(), request.originalUrl(), ref.roomNumber(), ref.active());
        return CommandResultDto.success(camera);
    }

    private CrudCommandJournalEntity newEntry(
            JournalRequest request,
            CommandResultStatus status,
            String payloadJson
    ) {
        Instant now = Instant.now();
        CrudCommandJournalEntity entry = new CrudCommandJournalEntity();
        entry.setOrgId(request.orgId());
        entry.setCorrelationId(request.correlationId());
        entry.setOperation(request.operation());
        entry.setRequestHash(request.requestHash());
        entry.setResultStatus(status);
        entry.setResultPayload(payloadJson);
        entry.setCreatedAt(now);
        entry.setExpiresAt(now.plus(retention));
        return entry;
    }

    private CommandErrorDto toPermanentDomainError(Throwable exception) {
        if (exception instanceof NoSuchElementException) {
            return new CommandErrorDto("NOT_FOUND", exception.getMessage(), null);
        }
        if (isPermanentStorageConstraint(exception)) {
            return new CommandErrorDto("INVALID_COMMAND", "Command data violates storage constraints", null);
        }
        return null;
    }

    private static boolean isJournalUniqueConflict(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < 32; depth++) {
            if (current instanceof ConstraintViolationException cve
                    && UNIQUE_CONSTRAINT_NAME.equalsIgnoreCase(cve.getConstraintName())) {
                return true;
            }
            if (current instanceof SQLException sqlException
                    && "23505".equals(sqlException.getSQLState())
                    && sqlException.getMessage() != null
                    && sqlException.getMessage().toLowerCase().contains(UNIQUE_CONSTRAINT_NAME)) {
                return true;
            }
            current = current.getCause();
        }
        return false;
    }

    private static boolean isPermanentStorageConstraint(Throwable throwable) {
        boolean targetsBusinessTable = false;
        boolean permanentBusinessConstraint = false;
        Throwable current = throwable;
        // Проходим цепочку причин один раз: любое упоминание таблицы журнала отменяет INVALID_COMMAND.
        for (int depth = 0; current != null && depth < 32; depth++) {
            if (isJournalSqlOrTable(current)) {
                return false;
            }
            if (!permanentBusinessConstraint) {
                if (current instanceof JDBCException jdbcException && targetsBusinessTableSql(jdbcException.getSQL())) {
                    targetsBusinessTable = true;
                }
                permanentBusinessConstraint = matchesBusinessConstraint(current, targetsBusinessTable);
            }
            current = current.getCause();
        }
        return permanentBusinessConstraint;
    }

    private static boolean matchesBusinessConstraint(Throwable throwable, boolean targetsBusinessTable) {
        if (throwable instanceof ConstraintViolationException cve && isBusinessConstraintName(cve.getConstraintName())) {
            return true;
        }
        if (throwable instanceof JDBCException jdbcException) {
            return targetsBusinessTable && isPermanentBusinessSqlState(jdbcException.getSQLState());
        }
        if (throwable instanceof SQLException sqlException) {
            boolean mentionsBusinessTable = targetsBusinessTable || targetsBusinessTableSql(sqlException.getMessage());
            return mentionsBusinessTable && isPermanentBusinessSqlState(sqlException.getSQLState());
        }
        return false;
    }

    private static boolean isPermanentBusinessSqlState(String state) {
        return state != null && PERMANENT_BUSINESS_SQL_STATES.contains(state);
    }

    private static boolean isJournalSqlOrTable(Throwable throwable) {
        if (throwable instanceof ConstraintViolationException cve
                && startsWithIgnoreCase(cve.getConstraintName(), JOURNAL_TABLE)) {
            return true;
        }
        if (throwable instanceof JDBCException jdbcException
                && containsIgnoreCase(jdbcException.getSQL(), JOURNAL_TABLE)) {
            return true;
        }
        return throwable instanceof SQLException sqlException
                && containsIgnoreCase(sqlException.getMessage(), JOURNAL_TABLE);
    }

    private static boolean isBusinessConstraintName(String constraintName) {
        for (String table : BUSINESS_TABLES) {
            if (startsWithIgnoreCase(constraintName, table)) {
                return true;
            }
        }
        return false;
    }

    private static boolean targetsBusinessTableSql(String text) {
        if (text == null || containsIgnoreCase(text, JOURNAL_TABLE)) {
            return false;
        }
        for (String table : BUSINESS_TABLES) {
            if (containsIgnoreCase(text, table)) {
                return true;
            }
        }
        return false;
    }

    private static boolean startsWithIgnoreCase(String text, String prefix) {
        return text != null && text.toLowerCase(Locale.ROOT).startsWith(prefix);
    }

    private static boolean containsIgnoreCase(String text, String fragment) {
        return text != null && text.toLowerCase(Locale.ROOT).contains(fragment);
    }

    private static void feedField(Mac mac, String value) {
        if (value == null) {
            mac.update((byte) 0);
            return;
        }
        byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
        mac.update((byte) 1);
        mac.update(ByteBuffer.allocate(Integer.BYTES).putInt(bytes.length).array());
        mac.update(bytes);
    }

    private String toJson(Object value, String payloadLabel) {
        if (value == null) {
            return null;
        }
        if (value instanceof CameraDto) {
            throw new IllegalArgumentException("Full CameraDto must not be persisted in command journal");
        }
        try {
            return jsonMapper.writeValueAsString(value);
        } catch (JacksonException exception) {
            throw new IllegalStateException("Failed to serialize " + payloadLabel, exception);
        }
    }

    private <T> T fromJson(String json, Class<T> targetType, String payloadLabel) {
        if (json == null) {
            return null;
        }
        try {
            return jsonMapper.readValue(json, targetType);
        } catch (JacksonException exception) {
            throw new IllegalStateException("Failed to deserialize " + payloadLabel, exception);
        }
    }

    private record JournalRequest(
            Long orgId,
            String correlationId,
            String operation,
            String requestHash,
            String originalUrl
    ) {
        @Override
        public String toString() {
            return "JournalRequest[orgId=" + orgId
                    + ", correlationId=" + correlationId
                    + ", operation=" + operation + "]";
        }
    }

    private record CameraJournalRef(
            UUID uuid,
            Long orgId,
            String roomNumber,
            boolean active
    ) {
    }
}
