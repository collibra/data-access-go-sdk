package internal

import (
	"context"
	"iter"

	"github.com/collibra/data-access-go-sdk/types"
)

type PageLoader[E any] func(ctx context.Context, cursor *string, limit int) (*types.PageInfo, []E, error)

// EdgeMapper returns the cursor and item of an edge. FetchPage skips nil items.
type EdgeMapper[T any, E any] func(edge *E) (*string, *T, error)

// FetchPage takes NextCursor from the last edge on the page, because PageInfo has no end cursor.
func FetchPage[T any, E any](ctx context.Context, request types.PageRequest, loadPage PageLoader[E], mapEdge EdgeMapper[T, E]) (types.Page[T], error) {
	if err := ctx.Err(); err != nil {
		return types.Page[T]{}, err //nolint:wrapcheck
	}

	pageInfo, edges, err := loadPage(ctx, request.After, PageSize(request.Limit))
	if err != nil {
		return types.Page[T]{}, err
	}

	items := make([]*T, 0, len(edges))

	var lastCursor *string

	for i := range edges {
		cursor, item, err := mapEdge(&edges[i])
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

	if pageInfo != nil && pageInfo.HasNextPage != nil && *pageInfo.HasNextPage {
		if lastCursor == nil {
			return types.Page[T]{}, types.ErrMissingPageCursor
		}

		page.NextCursor = lastCursor
	}

	return page, nil
}

// Iterate yields the items of every page, following NextCursor.
func Iterate[T any](ctx context.Context, fetchPage func(ctx context.Context, request types.PageRequest) (types.Page[T], error)) iter.Seq2[*T, error] {
	return func(yield func(*T, error) bool) {
		var request types.PageRequest

		for {
			page, err := fetchPage(ctx, request)
			if err != nil {
				yield(nil, err)

				return
			}

			for _, item := range page.Items {
				if err := ctx.Err(); err != nil {
					yield(nil, err)

					return
				}

				if !yield(item, nil) {
					return
				}
			}

			if page.NextCursor == nil {
				return
			}

			request.After = page.NextCursor
		}
	}
}

// PaginationExecutor is for list operations without a page function yet; the others use Iterate.
func PaginationExecutor[T any, E any](ctx context.Context, loadPageFn func(ctx context.Context, cursor *string) (*types.PageInfo, []E, error), edgeFn EdgeMapper[T, E]) iter.Seq2[*T, error] {
	loadPage := func(ctx context.Context, cursor *string, _ int) (*types.PageInfo, []E, error) {
		return loadPageFn(ctx, cursor)
	}

	return Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[T], error) {
		return FetchPage(ctx, request, loadPage, edgeFn)
	})
}

func PageSize(limit int) int {
	if limit <= 0 {
		return DefaultPageSize
	}

	return limit
}
