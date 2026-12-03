package com.collibra.dataaccess.sdk;

import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Tag;

/**
 * Base class of end-to-end tests, which run against a live server: COLLIBRA_URL, COLLIBRA_USER and
 * COLLIBRA_PASSWORD must be set. Run them with {@code ./gradlew e2eTest}.
 */
@Tag("e2e")
public abstract class E2eSupport {
    private E2eSupport() {}

    /** Creates a client from the environment; fails the test if a variable is missing. */
    public static CollibraClient createClient() {
        return CollibraClient.builder(env("COLLIBRA_URL"))
                .username(env("COLLIBRA_USER"))
                .password(env("COLLIBRA_PASSWORD"))
                .build();
    }

    private static String env(String key) {
        String value = System.getenv(key);
        if (value == null || value.isEmpty()) {
            return fail("Environment variable %s must be set for e2e tests".formatted(key));
        }
        return value;
    }
}
