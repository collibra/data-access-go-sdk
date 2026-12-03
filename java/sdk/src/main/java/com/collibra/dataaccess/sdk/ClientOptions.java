package com.collibra.dataaccess.sdk;

import java.net.http.HttpClient;
import java.time.Duration;

import org.slf4j.Logger;

import com.collibra.dataaccess.sdk.internal.Backoff;

/** Settings for {@link CollibraClient}, assembled by {@link CollibraClient.Builder}. */
record ClientOptions(
        String username,
        String password,
        HttpClient httpClient,
        Duration connectTimeout,
        Duration requestTimeout,
        Duration retryWaitMin,
        Duration retryWaitMax,
        int retryMax,
        Backoff backoff,
        String userAgent,
        Logger logger) {}
