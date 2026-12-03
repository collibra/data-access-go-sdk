package com.collibra.dataaccess.sdk;

import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Objects;
import java.util.function.Supplier;

import org.slf4j.Logger;

import com.collibra.dataaccess.sdk.internal.Backoff;
import com.collibra.dataaccess.sdk.internal.GraphQlClient;
import com.collibra.dataaccess.sdk.internal.HttpGraphQlClient;
import com.collibra.dataaccess.sdk.internal.OperationRegistry;
import com.collibra.dataaccess.sdk.services.AccessControlClient;
import com.collibra.dataaccess.sdk.services.AccessRequestClient;
import com.collibra.dataaccess.sdk.services.DataObjectClient;
import com.collibra.dataaccess.sdk.services.DataSourceClient;
import com.collibra.dataaccess.sdk.services.ExporterClient;
import com.collibra.dataaccess.sdk.services.GrantCategoryClient;
import com.collibra.dataaccess.sdk.services.ImporterClient;
import com.collibra.dataaccess.sdk.services.JobClient;
import com.collibra.dataaccess.sdk.services.RoleClient;
import com.collibra.dataaccess.sdk.services.SiteService;
import com.collibra.dataaccess.sdk.services.UserClient;

/**
 * Entry point of the Collibra Data Access SDK.
 *
 * <pre>{@code
 * try (CollibraClient client =
 *     CollibraClient.builder("https://data-access.example.com")
 *         .username("user")
 *         .password("secret")
 *         .build()) {
 *   User me = client.user().getCurrentUser();
 * }
 * }</pre>
 *
 * <p>The client and its service clients are thread-safe.
 */
public final class CollibraClient implements AutoCloseable {
    static final String DATA_ACCESS_API_PATH = "dataAccess";
    static final String GQL_API_PATH = "query";

    private final HttpClient ownedHttpClient;
    private final Lazy<AccessControlClient> accessControl;
    private final Lazy<AccessRequestClient> accessRequest;
    private final Lazy<DataObjectClient> dataObject;
    private final Lazy<DataSourceClient> dataSource;
    private final Lazy<ExporterClient> exporter;
    private final Lazy<GrantCategoryClient> grantCategory;
    private final Lazy<ImporterClient> importer;
    private final Lazy<JobClient> job;
    private final Lazy<RoleClient> role;
    private final Lazy<UserClient> user;
    private final Lazy<SiteService> site;

    private CollibraClient(GraphQlClient graphQl, HttpClient ownedHttpClient) {
        this.ownedHttpClient = ownedHttpClient;
        this.accessControl = new Lazy<>(() -> new AccessControlClient(graphQl));
        this.accessRequest = new Lazy<>(() -> new AccessRequestClient(graphQl));
        this.dataObject = new Lazy<>(() -> new DataObjectClient(graphQl));
        this.dataSource = new Lazy<>(() -> new DataSourceClient(graphQl));
        this.exporter = new Lazy<>(() -> new ExporterClient(graphQl));
        this.grantCategory = new Lazy<>(() -> new GrantCategoryClient(graphQl));
        this.importer = new Lazy<>(() -> new ImporterClient(graphQl));
        this.job = new Lazy<>(() -> new JobClient(graphQl));
        this.role = new Lazy<>(() -> new RoleClient(graphQl));
        this.user = new Lazy<>(() -> new UserClient(graphQl));
        this.site = new Lazy<>(() -> new SiteService(graphQl));
    }

    /**
     * Starts building a client.
     *
     * @param url the absolute HTTP(S) URL of the Collibra Data Access server
     */
    public static Builder builder(String url) {
        return new Builder(url);
    }

    public AccessControlClient accessControl() {
        return accessControl.get();
    }

    public AccessRequestClient accessRequest() {
        return accessRequest.get();
    }

    public DataObjectClient dataObject() {
        return dataObject.get();
    }

    public DataSourceClient dataSource() {
        return dataSource.get();
    }

    public ExporterClient exporter() {
        return exporter.get();
    }

    public GrantCategoryClient grantCategory() {
        return grantCategory.get();
    }

    public ImporterClient importer() {
        return importer.get();
    }

    public JobClient job() {
        return job.get();
    }

    public RoleClient role() {
        return role.get();
    }

    public UserClient user() {
        return user.get();
    }

    public SiteService site() {
        return site.get();
    }

    /** Releases the HTTP client, unless it was supplied by the caller. */
    @Override
    public void close() {
        if (ownedHttpClient != null) {
            ownedHttpClient.close();
        }
    }

    /** Builds a {@link CollibraClient}. */
    public static final class Builder {
        private final String url;
        private String username;
        private String password;
        private HttpClient httpClient;
        private Duration connectTimeout = Duration.ofSeconds(30);
        private Duration requestTimeout;
        private Duration retryWaitMin = Duration.ofMillis(550);
        private Duration retryWaitMax = Duration.ofSeconds(30);
        private int retryMax = 4;
        private Backoff backoff = Backoff.EXPONENTIAL;
        private String userAgent;
        private Logger logger;

        private Builder(String url) {
            this.url = url;
        }

        /** The user name for HTTP basic authentication. */
        public Builder username(String username) {
            this.username = username;
            return this;
        }

        /** The password for HTTP basic authentication. */
        public Builder password(String password) {
            this.password = password;
            return this;
        }

        /** How long to wait for a connection to be established. Defaults to 30 s, as in the Go SDK. */
        public Builder connectTimeout(Duration connectTimeout) {
            this.connectTimeout = Objects.requireNonNull(connectTimeout);
            return this;
        }

        /**
         * How long to wait for a response to a request, per attempt. Unlimited by default, as in the Go
         * SDK; set it so that a server that accepts a connection but never answers cannot block a
         * caller forever.
         */
        public Builder requestTimeout(Duration requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        /** The shortest wait before a retry. Defaults to 550 ms. */
        public Builder retryWaitMin(Duration retryWaitMin) {
            this.retryWaitMin = Objects.requireNonNull(retryWaitMin);
            return this;
        }

        /** The longest wait before a retry. Defaults to 30 s. */
        public Builder retryWaitMax(Duration retryWaitMax) {
            this.retryWaitMax = Objects.requireNonNull(retryWaitMax);
            return this;
        }

        /** How often a failed request is retried. Defaults to 4; zero disables retrying. */
        public Builder retryMax(int retryMax) {
            if (retryMax < 0) {
                throw new IllegalArgumentException("retryMax must not be negative");
            }
            this.retryMax = retryMax;
            return this;
        }

        /** Waits between retries with a linear, jittered backoff instead of an exponential one. */
        public Builder linearJitterBackoff() {
            this.backoff = Backoff.LINEAR_JITTER;
            return this;
        }

        /** Like {@link #linearJitterBackoff()}, but honours {@code Retry-After} on 429 responses. */
        public Builder rateLimitLinearJitterBackoff() {
            this.backoff = Backoff.RATE_LIMIT_LINEAR_JITTER;
            return this;
        }

        /** Overrides the default {@code User-Agent} header. */
        public Builder userAgent(String userAgent) {
            this.userAgent = userAgent;
            return this;
        }

        /** Where retries are logged. Defaults to this SDK's SLF4J logger. */
        public Builder logger(Logger logger) {
            this.logger = logger;
            return this;
        }

        /**
         * Uses an existing HTTP client instead of creating one. When set, the SDK adds no
         * authentication, {@code User-Agent} or retries, and the caller keeps ownership of the client.
         */
        public Builder httpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        /**
         * Builds the client.
         *
         * @throws IllegalArgumentException if the URL is empty or not an absolute HTTP(S) URL
         */
        public CollibraClient build() {
            URI uri = graphQlUri(url);
            ClientOptions options = new ClientOptions(
                    username,
                    password,
                    httpClient,
                    connectTimeout,
                    requestTimeout,
                    retryWaitMin,
                    retryWaitMax,
                    retryMax,
                    backoff,
                    userAgent,
                    logger);
            return create(uri, options);
        }
    }

    private static CollibraClient create(URI uri, ClientOptions options) {
        HttpClient owned = null;
        HttpClient http = options.httpClient();
        GraphQlClient graphQl;
        if (http != null) {
            graphQl = new HttpGraphQlClient(
                    http,
                    uri,
                    request -> {},
                    null,
                    OperationRegistry.bundled(),
                    0,
                    options.retryWaitMin(),
                    options.retryWaitMax(),
                    options.backoff(),
                    options.logger());
        } else {
            owned = HttpClient.newBuilder()
                    .followRedirects(HttpClient.Redirect.NORMAL)
                    .connectTimeout(options.connectTimeout())
                    .build();
            http = owned;
            String userAgent =
                    options.userAgent() != null && !options.userAgent().isEmpty()
                            ? options.userAgent()
                            : "Collibra Data Access SDK/" + version();
            String authorization = authorization(options.username(), options.password());
            graphQl = new HttpGraphQlClient(
                    http,
                    uri,
                    request -> {
                        request.header("User-Agent", userAgent);
                        if (authorization != null) {
                            request.header("Authorization", authorization);
                        }
                    },
                    options.requestTimeout(),
                    OperationRegistry.bundled(),
                    options.retryMax(),
                    options.retryWaitMin(),
                    options.retryWaitMax(),
                    options.backoff(),
                    options.logger());
        }
        return new CollibraClient(graphQl, owned);
    }

    private static String authorization(String username, String password) {
        boolean noUser = username == null || username.isEmpty();
        boolean noPassword = password == null || password.isEmpty();
        if (noUser && noPassword) {
            return null;
        }
        String credentials = (noUser ? "" : username) + ":" + (noPassword ? "" : password);
        return "Basic " + Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8));
    }

    private static String version() {
        String version = CollibraClient.class.getPackage().getImplementationVersion();
        return version != null ? version : "unknown";
    }

    /** Normalises the server URL to the GraphQL endpoint. */
    static URI graphQlUri(String url) {
        if (url == null || url.isEmpty()) {
            throw new IllegalArgumentException("url must not be empty");
        }
        URI parsed;
        try {
            parsed = new URI(url);
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException(
                    "url '%s' must be an absolute HTTP(S) URL: %s".formatted(url, e.getMessage()), e);
        }
        String scheme = parsed.getScheme();
        if (scheme == null
                || !(scheme.equalsIgnoreCase("http") || scheme.equalsIgnoreCase("https"))
                || parsed.getHost() == null) {
            throw new IllegalArgumentException("url '%s' must be an absolute HTTP(S) URL".formatted(url));
        }
        String api = url.endsWith("/") ? url : url + "/";
        if (!api.endsWith("/" + DATA_ACCESS_API_PATH + "/")) {
            api += DATA_ACCESS_API_PATH + "/";
        }
        return URI.create(api + GQL_API_PATH);
    }

    private static final class Lazy<T> {
        private final Supplier<T> factory;
        private volatile T value;

        Lazy(Supplier<T> factory) {
            this.factory = factory;
        }

        T get() {
            T result = value;
            if (result == null) {
                synchronized (this) {
                    result = value;
                    if (result == null) {
                        value = result = factory.get();
                    }
                }
            }
            return result;
        }
    }
}
