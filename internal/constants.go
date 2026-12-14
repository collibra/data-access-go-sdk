package internal

import "time"

const DataAccessApiPath = "dataAccess"

const GqlApiPath = "query"

const DefaultPageSize = 25

// DefaultRequestTimeout is above the backend's 30s request limit, so only a stalled connection hits it.
const DefaultRequestTimeout = 60 * time.Second
