package com.eduops.beta2.repository;

import com.eduops.beta2.entity.CrudCommandJournalEntity;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.Repository;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Optional;

public interface CrudCommandJournalRepository extends Repository<CrudCommandJournalEntity, Long> {

    CrudCommandJournalEntity saveAndFlush(CrudCommandJournalEntity entry);

    Optional<CrudCommandJournalEntity> findByOrgIdAndCorrelationId(Long orgId, String correlationId);

    @Modifying
    @Transactional
    @Query(value = """
            DELETE FROM crud_command_journal
            WHERE id IN (
                SELECT id FROM crud_command_journal
                WHERE expires_at < :now
                LIMIT :batchSize
            )
            """, nativeQuery = true)
    int deleteExpiredBatch(@Param("now") Instant now, @Param("batchSize") int batchSize);
}
