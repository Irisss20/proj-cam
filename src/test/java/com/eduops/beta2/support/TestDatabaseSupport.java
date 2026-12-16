package com.eduops.beta2.support;

import org.springframework.context.ApplicationContextInitializer;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.jdbc.core.JdbcTemplate;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;

/**
 * Ensures Spring integration tests connect exclusively to the isolated test database
 * and creates it before DataSource, Flyway, and Hibernate initialize.
 */
public final class TestDatabaseSupport implements ApplicationContextInitializer<ConfigurableApplicationContext> {
    public static final String EXPECTED_TEST_DATABASE = "proj_cam_test";

    @Override
    public void initialize(ConfigurableApplicationContext applicationContext) {
        ensureTestDatabaseExists(applicationContext.getEnvironment());
    }

    public static void ensureTestDatabaseExists(ConfigurableEnvironment environment) {
        String url = environment.getProperty("spring.datasource.url");
        String databaseName = extractPostgresDatabaseName(url);
        if (!EXPECTED_TEST_DATABASE.equals(databaseName)) {
            throw new IllegalStateException(
                    "Refusing to initialize test context on non-test database '" + databaseName
                            + "'; expected '" + EXPECTED_TEST_DATABASE + "'");
        }

        String password = resolvePassword(environment);
        if (password == null || password.isBlank()) {
            return;
        }

        String username = environment.getProperty("spring.datasource.username");
        if (username == null || username.isBlank()) {
            throw new IllegalStateException("spring.datasource.username must be configured for tests");
        }

        String adminUrl = replaceDatabaseName(url, "postgres");
        try (Connection conn = DriverManager.getConnection(adminUrl, username, password);
             PreparedStatement ps = conn.prepareStatement("SELECT 1 FROM pg_database WHERE datname = ?")) {
            ps.setString(1, EXPECTED_TEST_DATABASE);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) {
                    try (Statement st = conn.createStatement()) {
                        st.execute("CREATE DATABASE " + EXPECTED_TEST_DATABASE + " OWNER " + quoteIdentifier(username));
                    }
                }
            }
        } catch (SQLException exception) {
            throw new IllegalStateException("Failed to ensure isolated test database " + EXPECTED_TEST_DATABASE, exception);
        }
    }

    public static void requireTestDatabase(JdbcTemplate jdbcTemplate) {
        String currentDatabase = jdbcTemplate.queryForObject("SELECT current_database()", String.class);
        if (!EXPECTED_TEST_DATABASE.equals(currentDatabase)) {
            throw new IllegalStateException(
                    "Refusing to run destructive test operation on non-test database '" + currentDatabase
                            + "'; expected '" + EXPECTED_TEST_DATABASE + "'");
        }
    }

    private static String resolvePassword(ConfigurableEnvironment environment) {
        String password = environment.getProperty("spring.datasource.password");
        if (password != null && !password.isBlank()) {
            return password;
        }
        return environment.getProperty("DB_PASSWORD");
    }

    private static String extractPostgresDatabaseName(String url) {
        if (url == null || !url.startsWith("jdbc:postgresql://")) {
            throw new IllegalStateException("Expected PostgreSQL JDBC URL for tests, got: " + url);
        }
        int queryIndex = url.indexOf('?');
        String baseUrl = queryIndex >= 0 ? url.substring(0, queryIndex) : url;
        int slashIndex = baseUrl.lastIndexOf('/');
        if (slashIndex < "jdbc:postgresql://".length() || slashIndex == baseUrl.length() - 1) {
            throw new IllegalStateException("Cannot extract database name from JDBC URL: " + url);
        }
        return baseUrl.substring(slashIndex + 1);
    }

    private static String replaceDatabaseName(String url, String targetDatabase) {
        int queryIndex = url.indexOf('?');
        String baseUrl = queryIndex >= 0 ? url.substring(0, queryIndex) : url;
        String querySuffix = queryIndex >= 0 ? url.substring(queryIndex) : "";
        int slashIndex = baseUrl.lastIndexOf('/');
        return baseUrl.substring(0, slashIndex + 1) + targetDatabase + querySuffix;
    }

    private static String quoteIdentifier(String identifier) {
        if (!identifier.matches("[A-Za-z_][A-Za-z0-9_]*")) {
            throw new IllegalStateException("Invalid PostgreSQL owner identifier: " + identifier);
        }
        return "\"" + identifier + "\"";
    }
}
