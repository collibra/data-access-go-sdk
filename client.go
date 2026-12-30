package sdk

import (
	"errors"
	"fmt"
	"net/http"
	neturl "net/url"
	"strings"
	"sync"
	"time"

	gql "github.com/Khan/genqlient/graphql"
	"github.com/hashicorp/go-retryablehttp"

	"github.com/collibra/data-access-go-sdk/internal"
	"github.com/collibra/data-access-go-sdk/services"
)

type ClientOptions = func(*internal.ClientOptions)

type singletonClient[T any] struct {
	factory func() *T
	once    sync.Once
	client  *T
}

func newSingletonClient[C any, T any](client C, clientFactory func(client C) *T) singletonClient[T] {
	return singletonClient[T]{
		factory: func() *T {
			return clientFactory(client)
		},
	}
}

func (s *singletonClient[T]) Get() *T {
	s.once.Do(func() {
		s.client = s.factory()
	})

	return s.client
}

type CollibraClient struct {
	accessControlClient singletonClient[services.AccessControlClient]
	accessRequestClient singletonClient[services.AccessRequestClient]
	commentClient       singletonClient[services.CommentClient]
	dataObjectClient    singletonClient[services.DataObjectClient]
	dataSourceClient    singletonClient[services.DataSourceClient]
	exporterClient      singletonClient[services.ExporterClient]
	grantCategoryClient singletonClient[services.GrantCategoryClient]
	importerClient      singletonClient[services.ImporterClient]
	jobClient           singletonClient[services.JobClient]
	roleClient          singletonClient[services.RoleClient]
	userClient          singletonClient[services.UserClient]
	siteClient          singletonClient[services.SiteService]
}

func WithRetryWaitMin(d time.Duration) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.RetryWaitMin = d
	}
}

func WithRetryWaitMax(d time.Duration) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.RetryWaitMax = d
	}
}

func WithRetryMax(retries int) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.RetryMax = retries
	}
}

// WithRequestTimeout bounds each HTTP attempt, including the body read; default 60s, d <= 0 disables.
// A timeout before the response headers is retried; one during the body read is not. Ignored with WithHTTPClient.
func WithRequestTimeout(d time.Duration) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.RequestTimeout = d
	}
}

func WithLinearJitterBackoff() ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.Backoff = retryablehttp.LinearJitterBackoff
	}
}

func WithRateLimitLinearJitterBackoff() ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.Backoff = retryablehttp.RateLimitLinearJitterBackoff
	}
}

func WithUsername(username string) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.Username = username
	}
}

func WithPassword(password string) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.Password = password
	}
}

func WithUserAgent(userAgent string) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.UserAgent = userAgent
	}
}

func WithLogger(logger retryablehttp.Logger) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.Logger = logger
	}
}

func WithLeveledLogger(logger retryablehttp.LeveledLogger) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.LeveledLogger = logger
	}
}

// WithHTTPClient sets an existing HTTP client to use instead of creating one.
// When provided, all retry, auth, and logger options are ignored.
func WithHTTPClient(client *http.Client) ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.HTTPClient = client
	}
}

// WithRelativeURL lets NewClient take an empty or path-only URL, such as "" or "/".
// It requires WithHTTPClient, whose transport must set the scheme and host.
// A cookie Jar on the client won't send or store cookies, as it needs an absolute URL.
func WithRelativeURL() ClientOptions {
	return func(ops *internal.ClientOptions) {
		ops.RelativeURL = true
	}
}

func defaultClientOptions() internal.ClientOptions {
	return internal.ClientOptions{
		RetryWaitMin:   550 * time.Millisecond,
		RetryWaitMax:   30 * time.Second,
		RetryMax:       4,
		RequestTimeout: internal.DefaultRequestTimeout,
		Backoff:        retryablehttp.DefaultBackoff,
	}
}

// NewClient creates a new CollibraClient with the given credentials.
// url must be an absolute HTTP(S) URL, or a path when WithRelativeURL is set.
func NewClient(url string, options ...ClientOptions) (*CollibraClient, error) {
	ops := defaultClientOptions()

	for _, op := range options {
		op(&ops)
	}

	if ops.RelativeURL && ops.HTTPClient == nil {
		return nil, errors.New("WithRelativeURL requires WithHTTPClient")
	}

	if err := validateURL(url, ops.RelativeURL); err != nil {
		return nil, err
	}

	apiUrl := url
	if !strings.HasSuffix(apiUrl, "/") {
		apiUrl += "/"
	}

	if !strings.HasSuffix(apiUrl, "/"+internal.DataAccessApiPath+"/") {
		apiUrl += internal.DataAccessApiPath + "/"
	}

	gqlApiUrl := apiUrl + internal.GqlApiPath

	var client *http.Client
	if ops.HTTPClient != nil {
		client = ops.HTTPClient
	} else {
		client = internal.CreateHttpClient(&ops)
	}

	glcClient := gql.NewClient(gqlApiUrl, client)

	return &CollibraClient{
		accessControlClient: newSingletonClient(glcClient, services.NewAccessControlClient),
		accessRequestClient: newSingletonClient(glcClient, services.NewAccessRequestClient),
		commentClient:       newSingletonClient(glcClient, services.NewCommentClient),
		dataObjectClient:    newSingletonClient(glcClient, services.NewDataObjectClient),
		dataSourceClient:    newSingletonClient(glcClient, services.NewDataSourceClient),
		exporterClient:      newSingletonClient(glcClient, services.NewExporterClient),
		grantCategoryClient: newSingletonClient(glcClient, services.NewGrantCategoryClient),
		importerClient:      newSingletonClient(glcClient, services.NewImporterClient),
		jobClient:           newSingletonClient(glcClient, services.NewJobClient),
		roleClient:          newSingletonClient(glcClient, services.NewRoleClient),
		userClient:          newSingletonClient(glcClient, services.NewUserClient),
		siteClient:          newSingletonClient(glcClient, services.NewSiteService),
	}, nil
}

// validateURL accepts an absolute HTTP(S) URL, or an empty or path-only one if allowRelative is set.
func validateURL(url string, allowRelative bool) error {
	if url == "" {
		if allowRelative {
			return nil
		}

		return errors.New("url must not be empty")
	}

	// The API path is appended to the URL, so a query or fragment would swallow it.
	if strings.ContainsAny(url, "?#") {
		return fmt.Errorf("url %q must not have a query or fragment", url)
	}

	want := "an absolute HTTP(S) URL"
	if allowRelative {
		want += " or a path starting with a single /"
	}

	parsed, err := neturl.Parse(url)
	if err != nil {
		return fmt.Errorf("url %q must be %s: %w", url, want, err)
	}

	if parsed.Scheme != "" && parsed.Host != "" {
		return nil
	}

	// A leading "//" would turn the appended API path into a host, as in "//dataAccess/query".
	if allowRelative && strings.HasPrefix(url, "/") && !strings.HasPrefix(url, "//") {
		return nil
	}

	return fmt.Errorf("url %q must be %s", url, want)
}

// AccessControl returns the AccessControlClient
func (c *CollibraClient) AccessControl() *services.AccessControlClient {
	return c.accessControlClient.Get()
}

// AccessRequest returns the AccessRequestClient
func (c *CollibraClient) AccessRequest() *services.AccessRequestClient {
	return c.accessRequestClient.Get()
}

// DataObject returns the DataObjectClient
func (c *CollibraClient) DataObject() *services.DataObjectClient {
	return c.dataObjectClient.Get()
}

// DataSource returns the DataSourceClient
func (c *CollibraClient) DataSource() *services.DataSourceClient {
	return c.dataSourceClient.Get()
}

func (c *CollibraClient) Exporter() *services.ExporterClient {
	return c.exporterClient.Get()
}

// GrantCategory returns the GrantCategoryClient
func (c *CollibraClient) GrantCategory() *services.GrantCategoryClient {
	return c.grantCategoryClient.Get()
}

// Importer returns the ImporterClient
func (c *CollibraClient) Importer() *services.ImporterClient {
	return c.importerClient.Get()
}

// Comment returns the CommentClient
func (c *CollibraClient) Comment() *services.CommentClient {
	return c.commentClient.Get()
}

// Job returns the JobClient
func (c *CollibraClient) Job() *services.JobClient {
	return c.jobClient.Get()
}

// Role returns the RoleClient
func (c *CollibraClient) Role() *services.RoleClient {
	return c.roleClient.Get()
}

// User returns the UserClient
func (c *CollibraClient) User() *services.UserClient {
	return c.userClient.Get()
}

// Site returns the SiteService
func (c *CollibraClient) Site() *services.SiteService {
	return c.siteClient.Get()
}
