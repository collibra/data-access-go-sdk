package types

// Count is the result of a count query on an access control.
// Total and LimitedCount both nil means the backend returned no count for the access control.
// Total is nil when the backend could not determine an exact total, in which case LimitedCount may hold a capped value (for example "1000+").
type Count struct {
	Total        *int
	LimitedCount *string
}
