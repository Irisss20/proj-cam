package com.eduops.beta2.service.journal;

import com.eduops.beta2.repository.CrudCommandJournalRepository;
import com.eduops.beta2.service.journal.impl.CrudCommandJournalServiceImpl;
import jakarta.persistence.EntityManager;
import org.junit.jupiter.api.Test;
import org.springframework.transaction.PlatformTransactionManager;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.mockito.Mockito.mock;

class CrudCommandJournalServiceTest {

    @Test
    void computesDeterministicSixtyFourCharHmacSensitiveToPasswordAndNull() {
        CrudCommandJournalServiceImpl journalService = new CrudCommandJournalServiceImpl(
                mock(CrudCommandJournalRepository.class),
                mock(EntityManager.class),
                mock(PlatformTransactionManager.class),
                "stable-test-hmac-secret",
                Duration.ofDays(7)
        );

        String hashPass1 = journalService.computeHash("camera.create", 42L, "rtsp://cam", "101", "pass1", true);
        String hashPass1Again = journalService.computeHash("camera.create", 42L, "rtsp://cam", "101", "pass1", true);
        String hashPass2 = journalService.computeHash("camera.create", 42L, "rtsp://cam", "101", "pass2", true);
        String hashNullPass = journalService.computeHash("camera.create", 42L, "rtsp://cam", "101", null, true);

        assertEquals(64, hashPass1.length());
        assertEquals(hashPass1, hashPass1Again);
        assertNotEquals(hashPass1, hashPass2);
        assertNotEquals(hashPass1, hashNullPass);
    }
}
