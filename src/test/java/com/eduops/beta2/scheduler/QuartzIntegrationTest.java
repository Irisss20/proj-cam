package com.eduops.beta2.scheduler;

import com.eduops.beta2.support.TestDatabaseSupport;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.api.TestMethodOrder;
import org.quartz.Job;
import org.quartz.JobBuilder;
import org.quartz.JobDetail;
import org.quartz.JobExecutionContext;
import org.quartz.JobKey;
import org.quartz.Scheduler;
import org.quartz.SchedulerException;
import org.quartz.SimpleScheduleBuilder;
import org.quartz.SimpleTrigger;
import org.quartz.Trigger;
import org.quartz.TriggerBuilder;
import org.quartz.TriggerKey;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.ImportAutoConfiguration;
import org.springframework.boot.flyway.autoconfigure.FlywayAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.DataSourceTransactionManagerAutoConfiguration;
import org.springframework.boot.jdbc.autoconfigure.JdbcTemplateAutoConfiguration;
import org.springframework.boot.quartz.autoconfigure.QuartzAutoConfiguration;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.transaction.autoconfigure.TransactionAutoConfiguration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.quartz.LocalDataSourceJobStore;
import org.springframework.scheduling.quartz.SchedulerFactoryBean;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.ContextConfiguration;

import java.time.Instant;
import java.util.Date;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

@SpringBootTest(classes = QuartzIntegrationTest.class)
@ImportAutoConfiguration({
        DataSourceAutoConfiguration.class,
        DataSourceTransactionManagerAutoConfiguration.class,
        JdbcTemplateAutoConfiguration.class,
        TransactionAutoConfiguration.class,
        FlywayAutoConfiguration.class,
        QuartzAutoConfiguration.class
})
@ActiveProfiles("test")
@ContextConfiguration(initializers = TestDatabaseSupport.class)
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class QuartzIntegrationTest {
    private static final String TEST_GROUP = "it-group";
    private static final BlockingQueue<String> EXECUTED_JOBS = new LinkedBlockingQueue<>();

    @Autowired
    private Scheduler scheduler;

    @Autowired
    private SchedulerFactoryBean schedulerFactoryBean;

    @Autowired
    private JdbcTemplate jdbcTemplate;

    @BeforeAll
    void verifyIsolatedTestDatabase() {
        TestDatabaseSupport.requireTestDatabase(jdbcTemplate);
    }

    @BeforeEach
    void resetQuartzState() throws SchedulerException {
        EXECUTED_JOBS.clear();
        clearScheduler(scheduler);
    }

    @AfterAll
    void cleanup() throws SchedulerException {
        clearScheduler(scheduler);
    }

    @Test
    @Order(1)
    void shouldInitializeQuartz() throws Exception {
        Boolean v3Applied = jdbcTemplate.queryForObject(
                "SELECT success FROM flyway_schema_history WHERE version = '3'", Boolean.class);
        assertEquals(Boolean.TRUE, v3Applied);
        assertEquals(LocalDataSourceJobStore.class.getName(), scheduler.getMetaData().getJobStoreClass().getName());
        assertTrue(scheduler.getMetaData().isJobStoreSupportsPersistence());
        assertFalse(scheduler.isStarted(), "Quartz auto-startup must remain disabled on boot");
        assertTrue(scheduler.isInStandbyMode());

        scheduler.start();
        assertTrue(scheduler.isStarted());
        assertFalse(scheduler.isInStandbyMode());
    }

    @Test
    @Order(2)
    void shouldScheduleJob() throws Exception {
        JobKey jobKey = JobKey.jobKey("job-schedule", TEST_GROUP);
        TriggerKey triggerKey = TriggerKey.triggerKey("trig-schedule", TEST_GROUP);

        scheduler.scheduleJob(newRecordingJob(jobKey), newOneShotTrigger(triggerKey, jobKey, Instant.now()));
        assertTrue(scheduler.checkExists(jobKey));
        SimpleTrigger storedTrigger = assertInstanceOf(SimpleTrigger.class, scheduler.getTrigger(triggerKey));
        assertEquals(0, storedTrigger.getRepeatCount());

        scheduler.start();
        assertEquals(jobKey.getName(), awaitExecutedJob());
    }

    @Test
    @Order(3)
    void shouldRescheduleJob() throws Exception {
        JobKey jobKey = JobKey.jobKey("job-reschedule", TEST_GROUP);
        TriggerKey triggerKey = TriggerKey.triggerKey("trig-reschedule", TEST_GROUP);

        scheduler.scheduleJob(
                newRecordingJob(jobKey),
                newOneShotTrigger(triggerKey, jobKey, Instant.now().plusSeconds(60)));
        Trigger initialTrigger = scheduler.getTrigger(triggerKey);
        assertNotNull(initialTrigger);
        Date originalFireTime = initialTrigger.getNextFireTime();

        Trigger updatedTrigger = newOneShotTrigger(triggerKey, jobKey, Instant.now());
        Date rescheduledFireTime = scheduler.rescheduleJob(triggerKey, updatedTrigger);
        assertNotNull(rescheduledFireTime);
        assertTrue(rescheduledFireTime.before(originalFireTime));

        Trigger storedTrigger = scheduler.getTrigger(triggerKey);
        assertNotNull(storedTrigger);
        assertEquals(rescheduledFireTime, storedTrigger.getNextFireTime());

        scheduler.start();
        assertEquals(jobKey.getName(), awaitExecutedJob());
    }

    @Test
    @Order(4)
    void shouldDeleteJob() throws Exception {
        JobKey deletedJobKey = JobKey.jobKey("job-delete", TEST_GROUP);
        TriggerKey deletedTriggerKey = TriggerKey.triggerKey("trig-delete", TEST_GROUP);
        JobKey probeJobKey = JobKey.jobKey("job-after-delete", TEST_GROUP);
        TriggerKey probeTriggerKey = TriggerKey.triggerKey("trig-after-delete", TEST_GROUP);

        scheduler.scheduleJob(
                newRecordingJob(deletedJobKey),
                newOneShotTrigger(deletedTriggerKey, deletedJobKey, Instant.now()));
        assertTrue(scheduler.checkExists(deletedJobKey));

        assertTrue(scheduler.deleteJob(deletedJobKey));
        assertFalse(scheduler.checkExists(deletedJobKey));
        assertNull(scheduler.getTrigger(deletedTriggerKey));

        scheduler.scheduleJob(
                newRecordingJob(probeJobKey),
                newOneShotTrigger(probeTriggerKey, probeJobKey, Instant.now()));
        scheduler.start();

        assertEquals(probeJobKey.getName(), awaitExecutedJob());
        assertFalse(EXECUTED_JOBS.contains(deletedJobKey.getName()), "Deleted job must not execute");
    }

    @Test
    @Order(5)
    @DirtiesContext(methodMode = DirtiesContext.MethodMode.AFTER_METHOD)
    void shouldPersistJobAfterRestart() throws Exception {
        JobKey jobKey = JobKey.jobKey("job-restart", TEST_GROUP);
        TriggerKey triggerKey = TriggerKey.triggerKey("trig-restart", TEST_GROUP);

        assertTrue(scheduler.isInStandbyMode());
        scheduler.scheduleJob(newRecordingJob(jobKey), newOneShotTrigger(triggerKey, jobKey, Instant.now()));
        assertTrue(scheduler.checkExists(jobKey));

        schedulerFactoryBean.destroy();
        assertTrue(scheduler.isShutdown());

        schedulerFactoryBean.afterPropertiesSet();
        Scheduler restartedScheduler = schedulerFactoryBean.getObject();
        assertNotNull(restartedScheduler);
        assertNotSame(scheduler, restartedScheduler);
        assertFalse(restartedScheduler.isShutdown());
        assertFalse(restartedScheduler.isStarted());
        assertTrue(restartedScheduler.checkExists(jobKey));
        assertNotNull(restartedScheduler.getTrigger(triggerKey));

        restartedScheduler.start();
        assertEquals(jobKey.getName(), awaitExecutedJob());
        clearScheduler(restartedScheduler);
    }

    @Test
    @Order(6)
    void shouldExecuteMissedJob() throws Exception {
        JobKey jobKey = JobKey.jobKey("job-misfire", TEST_GROUP);
        TriggerKey triggerKey = TriggerKey.triggerKey("trig-misfire", TEST_GROUP);
        // Сдвиг > 60s (стандартный misfireThreshold) переводит одноразовый триггер в состояние misfire до старта
        Instant missedAt = Instant.now().minusSeconds(120);

        Trigger missedTrigger = TriggerBuilder.newTrigger()
                .withIdentity(triggerKey)
                .forJob(jobKey)
                .startAt(Date.from(missedAt))
                .withSchedule(SimpleScheduleBuilder.simpleSchedule()
                        .withRepeatCount(0)
                        .withMisfireHandlingInstructionFireNow())
                .build();

        assertTrue(scheduler.isInStandbyMode());
        scheduler.scheduleJob(newRecordingJob(jobKey), missedTrigger);
        assertTrue(scheduler.checkExists(jobKey));

        scheduler.start();
        assertEquals(jobKey.getName(), awaitExecutedJob());
    }

    private void clearScheduler(Scheduler target) throws SchedulerException {
        TestDatabaseSupport.requireTestDatabase(jdbcTemplate);
        if (target != null && !target.isShutdown()) {
            if (target.isStarted() && !target.isInStandbyMode()) {
                target.standby();
            }
            target.clear();
        }
    }

    private static JobDetail newRecordingJob(JobKey key) {
        return JobBuilder.newJob(RecordingTestJob.class)
                .withIdentity(key)
                .build();
    }

    private static Trigger newOneShotTrigger(TriggerKey key, JobKey jobKey, Instant fireAt) {
        return TriggerBuilder.newTrigger()
                .withIdentity(key)
                .forJob(jobKey)
                .startAt(Date.from(fireAt))
                .withSchedule(SimpleScheduleBuilder.simpleSchedule().withRepeatCount(0))
                .build();
    }

    private static String awaitExecutedJob() throws InterruptedException {
        String executedJob = EXECUTED_JOBS.poll(5, TimeUnit.SECONDS);
        assertNotNull(executedJob, "Timed out waiting for Quartz job execution");
        return executedJob;
    }

    public static class RecordingTestJob implements Job {
        @Override
        public void execute(JobExecutionContext context) {
            EXECUTED_JOBS.add(context.getJobDetail().getKey().getName());
        }
    }
}
