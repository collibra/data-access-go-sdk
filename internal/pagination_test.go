package internal

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/types"
)

func TestPaginationExecutor(t *testing.T) {
	t.Run("TestPaginationExecutor_Success", testPaginationExecutorSuccess)
	t.Run("TestPaginationExecutor_LoadPageError", testPaginationExecutorLoadPageError)
	t.Run("TestPaginationExecutor_EdgeFnError", testPaginationExecutorEdgeFnError)
	t.Run("TestPaginationExecutor_ExecutorCancel", testPaginationExecutorCancel)
}

func testPaginationExecutorSuccess(t *testing.T) {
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

	iterator := PaginationExecutor(ctx, mockLoadPageFn, mockEdgeFn)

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

func testPaginationExecutorLoadPageError(t *testing.T) {
	ctx := context.Background()
	expectedErr := errors.New("loadPage error")
	mockLoadPageFn := func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
		return nil, nil, expectedErr
	}
	mockEdgeFn := func(edge *int) (*string, *string, error) {
		return nil, nil, nil
	}

	iterator := PaginationExecutor(ctx, mockLoadPageFn, mockEdgeFn)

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

func testPaginationExecutorEdgeFnError(t *testing.T) {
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

	iterator := PaginationExecutor(ctx, mockLoadPageFn, mockEdgeFn)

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

func testPaginationExecutorCancel(t *testing.T) {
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

	iterator := PaginationExecutor(cancelCtx, mockLoadPageFn, mockEdgeFn)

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

// pagedLoader serves the items 0..total-1 in pages of pageSize, using the item index as cursor.
func pagedLoader(total, pageSize int, requestedCursors *[]*string) func(ctx context.Context, cursor *string) (*types.PageInfo, []int, error) {
	return func(_ context.Context, cursor *string) (*types.PageInfo, []int, error) {
		*requestedCursors = append(*requestedCursors, cursor)

		start := 0

		if cursor != nil {
			last, err := strconv.Atoi(*cursor)
			if err != nil {
				return nil, nil, err
			}

			start = last + 1
		}

		end := min(start+pageSize, total)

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

	var requested []*string

	loader := pagedLoader(7, 3, &requested)

	page, err := FetchPage(ctx, nil, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0", "item 1", "item 2"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "2", *page.NextCursor)

	page, err = FetchPage(ctx, page.NextCursor, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 3", "item 4", "item 5"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "5", *page.NextCursor)

	page, err = FetchPage(ctx, page.NextCursor, loader, intEdge)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 6"}, pageItems(page))
	assert.Nil(t, page.NextCursor)

	require.Len(t, requested, 3)
	assert.Nil(t, requested[0])
	assert.Equal(t, "2", *requested[1])
	assert.Equal(t, "5", *requested[2])
}

func TestFetchPage_EmptyResult(t *testing.T) {
	var requested []*string

	page, err := FetchPage(t.Context(), nil, pagedLoader(0, 3, &requested), intEdge)
	require.NoError(t, err)
	assert.Empty(t, page.Items)
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_NilPageInfoIsLastPage(t *testing.T) {
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return nil, []int{1}, nil
	}

	page, err := FetchPage(t.Context(), nil, loader, intEdge)
	require.NoError(t, err)
	assert.Len(t, page.Items, 1)
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_NextPageWithoutEdgesIsError(t *testing.T) {
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(true)}, nil, nil
	}

	_, err := FetchPage(t.Context(), nil, loader, intEdge)
	require.ErrorIs(t, err, types.ErrMissingPageCursor)
}

func TestFetchPage_NextPageWithoutCursorsIsError(t *testing.T) {
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(true)}, []int{0, 1}, nil
	}

	edgeFn := func(edge *int) (*string, *string, error) {
		item := fmt.Sprintf("item %d", *edge)

		return nil, &item, nil
	}

	_, err := FetchPage(t.Context(), nil, loader, edgeFn)
	require.ErrorIs(t, err, types.ErrMissingPageCursor)
}

func TestFetchPage_LastPageWithoutCursorsIsFine(t *testing.T) {
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(false)}, []int{0}, nil
	}

	edgeFn := func(edge *int) (*string, *string, error) {
		item := fmt.Sprintf("item %d", *edge)

		return nil, &item, nil
	}

	page, err := FetchPage(t.Context(), nil, loader, edgeFn)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0"}, pageItems(page))
	assert.Nil(t, page.NextCursor)
}

func TestFetchPage_SkipsNilItemsButKeepsCursor(t *testing.T) {
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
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

	page, err := FetchPage(t.Context(), nil, loader, edgeFn)
	require.NoError(t, err)
	assert.Equal(t, []string{"item 0", "item 1"}, pageItems(page))
	require.NotNil(t, page.NextCursor)
	assert.Equal(t, "2", *page.NextCursor)
}

func TestFetchPage_LoadPageError(t *testing.T) {
	loadErr := errors.New("load failed")
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return nil, nil, loadErr
	}

	_, err := FetchPage(t.Context(), nil, loader, intEdge)
	require.ErrorIs(t, err, loadErr)
}

func TestFetchPage_EdgeFnError(t *testing.T) {
	edgeErr := errors.New("edge failed")
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		return &types.PageInfo{HasNextPage: new(false)}, []int{0}, nil
	}
	edgeFn := func(*int) (*string, *string, error) {
		return nil, nil, edgeErr
	}

	_, err := FetchPage(t.Context(), nil, loader, edgeFn)
	require.ErrorIs(t, err, edgeErr)
}

func TestFetchPage_CancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	called := false
	loader := func(context.Context, *string) (*types.PageInfo, []int, error) {
		called = true

		return nil, nil, nil
	}

	_, err := FetchPage(ctx, nil, loader, intEdge)
	require.ErrorIs(t, err, context.Canceled)
	assert.False(t, called)
}

func TestPageSize(t *testing.T) {
	assert.Equal(t, DefaultPageSize, PageSize(0))
	assert.Equal(t, DefaultPageSize, PageSize(-1))
	assert.Equal(t, 10, PageSize(10))
	assert.Equal(t, 50, PageSize(50))
}
