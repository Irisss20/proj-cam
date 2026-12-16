package com.eduops.beta2.listener;

import com.eduops.beta2.service.messaging.CommandResultPublisherService;
import com.eduops.beta2.service.messaging.ResultPublishException;
import org.hibernate.TransactionException;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.listener.ListenerExecutionFailedException;
import org.springframework.amqp.support.converter.MessageConversionException;
import org.springframework.orm.jpa.JpaSystemException;
import org.springframework.transaction.CannotCreateTransactionException;

import java.sql.SQLException;
import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

class CommandListenerErrorHandlerTest {

    @Test
    void publishesInvalidJsonAndRejectsMalformedMessageWithoutRequeue() {
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CommandListenerErrorHandler errorHandler = new CommandListenerErrorHandler(publisher, Duration.ofMillis(10));

        MessageProperties props = new MessageProperties();
        props.setCorrelationId("42_3_corr");
        ListenerExecutionFailedException badJson = new ListenerExecutionFailedException(
                "bad json", new MessageConversionException("parse error"), new Message(new byte[0], props));

        assertThrows(AmqpRejectAndDontRequeueException.class, () -> errorHandler.handleError(badJson));
        verify(publisher).publishError("42_3_corr", "INVALID_JSON", "Malformed command payload", null);
    }

    @Test
    void rethrowsSameResultPublishException() {
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CommandListenerErrorHandler errorHandler = new CommandListenerErrorHandler(publisher, Duration.ofMillis(10));

        ResultPublishException publishError = new ResultPublishException("no route");

        ResultPublishException thrown = assertThrows(
                ResultPublishException.class,
                () -> errorHandler.handleError(publishError));
        assertSame(publishError, thrown);
        verifyNoInteractions(publisher);
    }

    @Test
    void rethrowsSameListenerExceptionOnTransientDatabaseAndRollbackFailures() {
        CommandResultPublisherService publisher = mock(CommandResultPublisherService.class);
        CommandListenerErrorHandler errorHandler = new CommandListenerErrorHandler(publisher, Duration.ofMillis(10));

        MessageProperties props = new MessageProperties();
        props.setCorrelationId("42_3_corr");

        ListenerExecutionFailedException dbDown = new ListenerExecutionFailedException(
                "db down", new CannotCreateTransactionException("db unavailable"), new Message(new byte[0], props));
        ListenerExecutionFailedException thrownDbDown = assertThrows(
                ListenerExecutionFailedException.class,
                () -> errorHandler.handleError(dbDown));
        assertSame(dbDown, thrownDbDown);

        ListenerExecutionFailedException rollbackOnClosedConn = new ListenerExecutionFailedException(
                "rollback failed",
                new JpaSystemException(new TransactionException(
                        "Unable to rollback against JDBC Connection", new SQLException("Connection is closed"))),
                new Message(new byte[0], props));
        ListenerExecutionFailedException thrownRollback = assertThrows(
                ListenerExecutionFailedException.class,
                () -> errorHandler.handleError(rollbackOnClosedConn));
        assertSame(rollbackOnClosedConn, thrownRollback);

        verifyNoInteractions(publisher);
    }
}
