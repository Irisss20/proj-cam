package com.eduops.beta2.support;

import com.eduops.beta2.service.messaging.ResultPublishException;
import org.hibernate.TransactionException;
import org.hibernate.exception.JDBCConnectionException;
import org.hibernate.exception.LockAcquisitionException;
import org.springframework.amqp.AmqpConnectException;
import org.springframework.amqp.AmqpIOException;
import org.springframework.amqp.AmqpTimeoutException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.RecoverableDataAccessException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionTimedOutException;

import java.net.ConnectException;
import java.net.SocketException;
import java.net.SocketTimeoutException;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;
import java.util.Locale;

/**
 * Определяет временные сбои БД, брокера и сети, при которых команду следует вернуть в очередь на повтор.
 */
public final class InfrastructureExceptionClassifier {

    private InfrastructureExceptionClassifier() {
    }

    public static boolean isTransient(Throwable throwable) {
        Throwable current = throwable;
        for (int depth = 0; current != null && depth < 32; depth++) {
            if (current instanceof ResultPublishException
                    || current instanceof TransientDataAccessException
                    || current instanceof RecoverableDataAccessException
                    || current instanceof DataAccessResourceFailureException
                    || current instanceof CannotCreateTransactionException
                    || current instanceof TransactionTimedOutException
                    || current instanceof JDBCConnectionException
                    || current instanceof LockAcquisitionException
                    || current instanceof TransactionException
                    || current instanceof SQLTransientException
                    || current instanceof SQLRecoverableException
                    || current instanceof ConnectException
                    || current instanceof SocketException
                    || current instanceof SocketTimeoutException
                    || current instanceof AmqpConnectException
                    || current instanceof AmqpIOException
                    || current instanceof AmqpTimeoutException) {
                return true;
            }
            if (current instanceof SQLException sqlException) {
                String state = sqlException.getSQLState();
                if (state != null && (state.startsWith("08")
                        || state.startsWith("40")
                        || state.startsWith("53")
                        || state.startsWith("57P"))) {
                    return true;
                }
                String message = sqlException.getMessage();
                if (message != null && message.toLowerCase(Locale.ROOT).contains("connection is closed")) {
                    return true;
                }
            }
            current = current.getCause();
        }
        return false;
    }
}
