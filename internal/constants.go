package internal

const DataAccessApiPath = "dataAccess"

const GqlApiPath = "query"

// DefaultPageSize is the page size used by the list iterators and when a caller passes no limit.
// It is not an upper bound: larger limits are sent to the server as is, and the server applies its own cap (currently 150).
const DefaultPageSize = 25
