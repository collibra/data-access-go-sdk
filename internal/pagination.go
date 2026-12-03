package internal

import (
	"context"
	"iter"

	"github.com/collibra/data-access-go-sdk/types"
)

func PaginationExecutor[T any, E any](ctx context.Context, loadPageFn func(ctx context.Context, cursor *string) (*types.PageInfo, []E, error), edgeFn func(edge *E) (*string, *T, error)) iter.Seq2[*T, error] {
	return func(yield func(*T, error) bool) {
		var (
			hasNext    = true
			lastCursor *string
			edges      []E
			edgeIndex  int
		)

		for {
			if err := ctx.Err(); err != nil {
				yield(nil, err)
				return
			}

			if edgeIndex >= len(edges) {
				if !hasNext {
					return
				}

				// Fetch the next page of data.
				pageInfo, newEdges, err := loadPageFn(ctx, lastCursor)
				if err != nil {
					yield(nil, err)
					return
				}

				// Reset state for the new page.
				edges = newEdges
				edgeIndex = 0

				// Determine if there is a subsequent page.
				hasNext = pageInfo != nil && pageInfo.HasNextPage != nil && *pageInfo.HasNextPage

				// If the new page is empty, loop again to fetch the next one or exit.
				if len(edges) == 0 {
					continue
				}
			}

			// Process the current item (edge) from the page.
			edge := &edges[edgeIndex]
			edgeIndex++ // Move to the next item for the next iteration.

			cursor, item, err := edgeFn(edge)
			if err != nil {
				yield(nil, err)
				return
			}

			// Update the cursor for the next page load.
			if cursor != nil {
				lastCursor = cursor
			}

			// Skip nil items, as in the original function.
			if item == nil {
				continue
			}

			// Yield the processed item. If yield returns false, the consumer
			// has stopped iterating, so we should stop as well.
			if !yield(item, nil) {
				return
			}
		}
	}
}

// FetchPage loads a single page starting after the given cursor.
// The returned NextCursor is the cursor of the last edge on the page, or nil if there is no next page.
// If the server reports a next page but no edge on the page carries a cursor, types.ErrMissingPageCursor is returned,
// so a truncated result is not mistaken for the last page.
func FetchPage[T any, E any](ctx context.Context, after *string, loadPageFn func(ctx context.Context, cursor *string) (*types.PageInfo, []E, error), edgeFn func(edge *E) (*string, *T, error)) (types.Page[T], error) {
	if err := ctx.Err(); err != nil {
		return types.Page[T]{}, err //nolint:wrapcheck
	}

	pageInfo, edges, err := loadPageFn(ctx, after)
	if err != nil {
		return types.Page[T]{}, err
	}

	items := make([]*T, 0, len(edges))

	var lastCursor *string

	for i := range edges {
		cursor, item, err := edgeFn(&edges[i])
		if err != nil {
			return types.Page[T]{}, err
		}

		if cursor != nil {
			lastCursor = cursor
		}

		if item != nil {
			items = append(items, item)
		}
	}

	page := types.Page[T]{Items: items}

	hasNext := pageInfo != nil && pageInfo.HasNextPage != nil && *pageInfo.HasNextPage
	if hasNext {
		if lastCursor == nil {
			return types.Page[T]{}, types.ErrMissingPageCursor
		}

		page.NextCursor = lastCursor
	}

	return page, nil
}

// PageSize returns the page size to use for a requested limit, falling back to DefaultPageSize when limit is not positive.
// Limits above DefaultPageSize are returned unchanged; the server applies its own cap (currently 150).
func PageSize(limit int) int {
	if limit <= 0 {
		return DefaultPageSize
	}

	return limit
}
