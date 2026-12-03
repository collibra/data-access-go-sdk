package internal

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/types"
)

// iterateLoader iterates over a loader that ignores the limit, through Iterate and FetchPage.
func iterateLoader[T any, E any](ctx context.Context, loadPageFn func(ctx context.Context, cursor *string) (*types.PageInfo, []E, error), edgeFn EdgeMapper[T, E]) iter.Seq2[*T, error] {
	loadPage := func(ctx context.Context, cursor *string, _ int) (*types.PageInfo, []E, error) {
		return loadPageFn(ctx, cursor)
	}

	return Iterate(ctx, func(ctx context.Context, request types.PageRequest) (types.Page[T], error) {
		return FetchPage(ctx, request, loadPage, edgeFn)
	})
}

func TestIterateLoader(t *testing.T) {
	t.Run("TestIterateLoader_Success", testIterateLoaderSuccess)
	t.Run("TestIterateLoader_LoadPageError", testIterateLoaderLoadPageError)
	t.Run("TestIterateLoader_EdgeFnError", testIterateLoaderEdgeFnError)
	t.Run("TestIterateLoader_ExecutorCancel", testIterateLoaderCancel)
}

func testIterateLoaderSuccess(t *testing.T) {
	ctx := context.Background()

	mockLoadPageFn := func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
		pageNr := 0

		if cursor != nil {
			cursorId, _ := strconv.Atoi(*cursor)
			pageNr = (cursorId / 3) + 1
		}

		if pageNr < 2 {
			pageInfo := &types.PageInfo{HasNextPage: new(true)}
			pageOffset := 3 * pageNr
			edges := []int{pageOffset, pageOffset + 1, pageOffset + 2}

			return pageInfo, edges, nil
		} else {
			pageInfo := &types.PageInfo{HasNextPage: new(false)}
			pageOffset := 3 * pageNr
			edges := []int{pageOffset, pageOffset + 1}
			return pageInfo, edges, nil
		}
	}
	mockEdgeFn := func(edge *int) (*string, *string, error) {
		cursor := fmt.Sprintf("%d", *edge)
		item := fmt.Sprintf("item %d", *edge)

		return &cursor, &item, nil
	}

	iterator := iterateLoader(ctx, mockLoadPageFn, mockEdgeFn)

	var items []string

	iterator(func(item *string, err error) bool {
		if err != nil {
			t.Errorf("Error encountered: %v", err)
			return false
		}

		items = append(items, *item)

		return true
	})

	assert.Equal(t, []string{"item 0", "item 1", "item 2", "item 3", "item 4", "item 5", "item 6", "item 7"}, items)
}

func testIterateLoaderLoadPageError(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("loadPage error")
	mockLoadPageFn := func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
		return nil, nil, expectedErr
	}
	mockEdgeFn := func(edge *int) (*string, *string, error) {
		return nil, nil, nil
	}

	iterator := iterateLoader(ctx, mockLoadPageFn, mockEdgeFn)

	var receivedError error
	var itemsReceived int

	iterator(func(item *string, err error) bool {
		if err != nil {
			receivedError = err
			return false
		}

		itemsReceived++

		return true
	})

	require.ErrorIs(t, receivedError, expectedErr)
	assert.Equal(t, 0, itemsReceived)
}

func testIterateLoaderEdgeFnError(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("edgeFn error")
	mockLoadPageFn := func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
		pageInfo := &types.PageInfo{HasNextPage: new(true)}
		edges := []int{1, 2, 3}
		return pageInfo, edges, nil
	}
	mockEdgeFn := func(edge *int) (*string, *string, error) {
		return nil, nil, expectedErr
	}

	iterator := iterateLoader(ctx, mockLoadPageFn, mockEdgeFn)

	var receivedError error
	var itemsReceived int

	iterator(func(item *string, err error) bool {
		if err != nil {
			receivedError = err
			return false
		}

		itemsReceived++

		return true
	})

	require.ErrorIs(t, receivedError, expectedErr)
	assert.Equal(t, 0, itemsReceived)
}

func testIterateLoaderCancel(t *testing.T) {
	ctx := context.Background()

	cancelCtx, cancelFn := context.WithCancel(ctx)
	defer cancelFn()

	mockLoadPageFn := func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
		pageNr := 0

		if cursor != nil {
			cursorId, _ := strconv.Atoi(*cursor)
			pageNr = (cursorId / 3) + 1
		}

		if pageNr < 2 {
			pageInfo := &types.PageInfo{HasNextPage: new(true)}
			pageOffset := 3 * pageNr
			edges := []int{pageOffset, pageOffset + 1, pageOffset + 2}

			return pageInfo, edges, nil
		} else {
			pageInfo := &types.PageInfo{HasNextPage: new(false)}
			pageOffset := 3 * pageNr
			edges := []int{pageOffset, pageOffset + 1}
			return pageInfo, edges, nil
		}
	}
	mockEdgeFn := func(edge *int) (*string, *string, error) {
		cursor := fmt.Sprintf("%d", *edge)
		item := fmt.Sprintf("item %d", *edge)

		return &cursor, &item, nil
	}

	iterator := iterateLoader(cancelCtx, mockLoadPageFn, mockEdgeFn)

	var items []string
	var errEncountered error

	iterator(func(item *string, err error) bool {
		if err != nil {
			errEncountered = err
			return false
		}

		items = append(items, *item)

		if len(items) == 5 {
			cancelFn()
		}

		return true
	})

	assert.Equal(t, []string{"item 0", "item 1", "item 2", "item 3", "item 4"}, items)
	assert.ErrorIs(t, errEncountered, context.Canceled)
}

// pagedLoader serves the items 0..total-1 in pages of limit items, using the item index as cursor.
// It records the cursor and limit of every call.
func pagedLoader(total int, requestedCursors *[]*string, requestedLimits *[]int) PageLoader[int] {
	return func(_ context.Context, cursor *string, limit int) (*types.PageInfo, []int, error) {
		*requestedCursors = append(*requestedCursors, cursor)
		*requestedLimits = append(*requestedLimits, limit)

		start := 0

		if cursor != nil {
			last, err := strconv.Atoi(*cursor)
			if err != nil {
				return nil, nil, err
			}

			start = last + 1
		}

		end := min(start+limit, total)

		edges := make([]int, 0, end-start)
		for i := start; i < end; i++ {
			edges = append(edges, i)
		}

		return &types.PageInfo{HasNextPage: new(end < total)}, edges, nil
	}
}

func intEdge(edge *int) (*string, *string, error) {
	cursor := strconv.Itoa(*edge)
	item := fmt.Sprintf("item %d", *edge)

	return &cursor, &item, nil
}

func pageItems(page types.Page[string]) []string {
	items := make([]string, 0, len(page.Items))
	for _, item := range page.Items {
		items = append(items, *item)
	}

	return items
}

func TestFetchPage_WalksAllPages(t *testing.T) {
	ctx := t.Context()

	var (
		requested []*string
		limits    []int
	)

	loader := pagedLoader(7, &requested, &limits)

	page, err := FetchPage(ctx, types.PageRequest{Limit: 3}, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0", "item 1", "item 2"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "2", *page.NextCursor)

	page, err = FetchPage(ctx, types.PageRequest{After: page.NextCursor, Limit: 3}, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 3", "item 4", "item 5"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "5", *page.NextCursor)

	page, err = FetchPage(ctx, types.PageRequest{After: page.NextCursor, Limit: 3}, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 6"}, pageItems(page))
	assert.Nil(t, page.NextCursor)

	require.Len(t, requested, 3)
	assert.Nil(t, requested[0])
	assert.Equal(t, "2", *requested[1])
	assert.Equal(t, "5", *requested[2])
	assert.Equal(t, []int{3, 3, 3}, limits)
}

func TestFetchPage_DefaultLimit(t *testing.T) {
	var (
		requested []*string
		limits    []int
	)

	_, err := FetchPage(t.Context(), types.PageRequest{}, pagedLoader(30, &requested, &limits), intEdge)
	require.NoError(t, err)
	assert.Equal(t, []int{DefaultPageSize}, limits)
}

func TestFetchPage_EmptyResult(t *testing.T) {
	var (
		requested []*string
		limits    []int
	)

	page, err := FetchPage(t.Context(), types.PageRequest{Limit: 3}, pagedLoader(0, &requested, &limits), intEdge)
	require.NoError(t, err)
	assert.Empty(t, page.Items)
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_NilPageInfoIsLastPage(t *testing.T) {
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return nil, []int{1}, nil
	}

	page, err := FetchPage(t.Context(), types.PageRequest{}, loader, intEdge)
	require.NoError(t, err)
	assert.Len(t, page.Items, 1)
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_NextPageWithoutEdgesIsError(t *testing.T) {
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(true)}, nil, nil
	}

	_, err := FetchPage(t.Context(), types.PageRequest{}, loader, intEdge)
	require.ErrorIs(t, err, types.ErrMissingPageCursor)
}

func TestFetchPage_NextPageWithoutCursorsIsError(t *testing.T) {
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(true)}, []int{0, 1}, nil
	}

	edgeFn := func(edge *int) (*string, *string, error) {
		item := fmt.Sprintf("item %d", *edge)

		return nil, &item, nil
	}

	_, err := FetchPage(t.Context(), types.PageRequest{}, loader, edgeFn)
	require.ErrorIs(t, err, types.ErrMissingPageCursor)
}

func TestFetchPage_LastPageWithoutCursorsIsFine(t *testing.T) {
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(false)}, []int{0}, nil
	}

	edgeFn := func(edge *int) (*string, *string, error) {
		item := fmt.Sprintf("item %d", *edge)

		return nil, &item, nil
	}

	page, err := FetchPage(t.Context(), types.PageRequest{}, loader, edgeFn)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0"}, pageItems(page))
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_SkipsNilItemsButKeepsCursor(t *testing.T) {
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(true)}, []int{0, 1, 2}, nil
	}

	edgeFn := func(edge *int) (*string, *string, error) {
		cursor := strconv.Itoa(*edge)
		if *edge == 2 {
			return &cursor, nil, nil
		}

		item := fmt.Sprintf("item %d", *edge)

		return &cursor, &item, nil
	}

	page, err := FetchPage(t.Context(), types.PageRequest{}, loader, edgeFn)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0", "item 1"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "2", *page.NextCursor)
}

func TestFetchPage_LoadPageError(t *testing.T) {
	loadErr := errors.New("load failed")
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return nil, nil, loadErr
	}

	_, err := FetchPage(t.Context(), types.PageRequest{}, loader, intEdge)
	require.ErrorIs(t, err, loadErr)
}

func TestFetchPage_EdgeFnError(t *testing.T) {
	edgeErr := errors.New("edge failed")
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(false)}, []int{0}, nil
	}
	edgeFn := func(*int) (*string, *string, error) {
		return nil, nil, edgeErr
	}

	_, err := FetchPage(t.Context(), types.PageRequest{}, loader, edgeFn)
	require.ErrorIs(t, err, edgeErr)
}

func TestFetchPage_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	called := false
	loader := func(context.Context, *string, int) (*types.PageInfo, []int, error) {
		called = true

		return nil, nil, nil
	}

	_, err := FetchPage(ctx, types.PageRequest{}, loader, intEdge)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, called)
}

func TestPageSize(t *testing.T) {
	assert.Equal(t, DefaultPageSize, PageSize(0))
	assert.Equal(t, DefaultPageSize, PageSize(-1))
	assert.Equal(t, 10, PageSize(10))
	assert.Equal(t, 50, PageSize(50))
}

func collect(t *testing.T, seq func(yield func(*string, error) bool)) ([]string, error) {
	t.Helper()

	var items []string

	for item, err := range seq {
		if err != nil {
			return items, err
		}

		items = append(items, *item)
	}

	return items, nil
}

func TestIterate_FollowsNextCursor(t *testing.T) {
	var (
		requested []*string
		limits    []int
	)

	loader := pagedLoader(7, &requested, &limits)

	items, err := collect(t, Iterate(t.Context(), func(ctx context.Context, request types.PageRequest) (types.Page[string], error) {
		request.Limit = 3

		return FetchPage(ctx, request, loader, intEdge)
	}))
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0", "item 1", "item 2", "item 3", "item 4", "item 5", "item 6"}, items)
	require.Len(t, requested, 3)
	assert.Nil(t, requested[0])
}

func TestIterate_StopsLoadingWhenConsumerStops(t *testing.T) {
	var (
		requested []*string
		limits    []int
	)

	loader := pagedLoader(7, &requested, &limits)

	for _, err := range Iterate(t.Context(), func(ctx context.Context, request types.PageRequest) (types.Page[string], error) {
		request.Limit = 3

		return FetchPage(ctx, request, loader, intEdge)
	}) {
		require.NoError(t, err)

		break
	}

	assert.Len(t, requested, 1)
}

func TestIterate_MissingCursorIsError(t *testing.T) {
	calls := 0
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		calls++

		return &types.PageInfo{HasNextPage: new(true)}, nil, nil
	}

	_, err := collect(t, iterateLoader(t.Context(), loader, intEdge))
	require.ErrorIs(t, err, types.ErrMissingPageCursor)
	assert.Equal(t, 1, calls)
}
