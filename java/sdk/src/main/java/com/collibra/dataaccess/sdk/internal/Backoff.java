package com.collibra.dataaccess.sdk.internal;

import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.ThreadLocalRandom;

/** How long to wait before the next attempt. */
@FunctionalInterface
public interface Backoff {
    /**
     * Computes the wait before a retry.
     *
     * @param min the minimum wait
     * @param max the maximum wait
     * @param attempt the zero-based number of the retry that is about to happen
     * @param response the last response, or {@code null} after a transport failure
     */
    Duration wait(Duration min, Duration max, int attempt, HttpResponse<?> response);

    /** Exponential backoff that honours {@code Retry-After} on 429 and 503. */
    Backoff EXPONENTIAL = (min, max, attempt, response) -> {
        Duration retryAfter = retryAfter(response, true);
        if (retryAfter != null) {
            return retryAfter;
        }
        double wait = min.toNanos() * Math.pow(2, attempt);
        return wait >= max.toNanos() || Double.isInfinite(wait) ? max : Duration.ofNanos((long) wait);
    };

    /** Waits between {@code min} and {@code max}, multiplied by the retry number. */
    Backoff LINEAR_JITTER = (min, max, attempt, response) -> {
        long span = Math.max(0, max.toNanos() - min.toNanos());
        long jitter = span == 0 ? 0 : ThreadLocalRandom.current().nextLong(span);
        return Duration.ofNanos((min.toNanos() + jitter) * (attempt + 1L));
    };

    /** Like {@link #LINEAR_JITTER}, but honours {@code Retry-After} on 429. */
    Backoff RATE_LIMIT_LINEAR_JITTER = (min, max, attempt, response) -> {
        Duration retryAfter = response != null && response.statusCode() == 429 ? retryAfter(response, false) : null;
        return retryAfter != null ? retryAfter : LINEAR_JITTER.wait(min, max, attempt, response);
    };

    private static Duration retryAfter(HttpResponse<?> response, boolean include503) {
        if (response == null || !(response.statusCode() == 429 || include503 && response.statusCode() == 503)) {
            return null;
        }
        return response.headers()
                .firstValue("Retry-After")
                .map(Backoff::parseRetryAfter)
                .orElse(null);
    }

    private static Duration parseRetryAfter(String value) {
        try {
            return Duration.ofSeconds(Long.parseLong(value.strip()));
        } catch (NumberFormatException e) {
            try {
                Duration until = Duration.between(
                        Instant.now(),
                        ZonedDateTime.parse(value, DateTimeFormatter.RFC_1123_DATE_TIME)
                                .toInstant());
                return until.isNegative() ? Duration.ZERO : until;
            } catch (java.time.format.DateTimeParseException ignored) {
                return null;
            }
        }
    }
}
