package services_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/Khan/genqlient/graphql"
	"github.com/stretchr/testify/require"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

func TestListDataSourcesPageCursorAndLimit(t *testing.T) {
	tests := map[string]struct {
		limit         int
		wantPageSizes []int
	}{
		"limit 1":           {limit: 1, wantPageSizes: []int{1, 1, 1, 1, 1}},
		"limit 2":           {limit: 2, wantPageSizes: []int{2, 2, 1}},
		"limit exact total": {limit: 5, wantPageSizes: []int{5}},
		"limit above total": {limit: 100, wantPageSizes: []int{5}},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			client, closeServer := newPaginationDataSourceClient()
			defer closeServer()

			var (
				pageSizes []int
				names     []string
				request   = types.PageRequest{Limit: tt.limit}
			)

			for len(pageSizes) <= len(paginationDataSourceNames) {
				page, err := client.ListDataSourcesPage(context.Background(), request)
				require.NoError(t, err)

				pageSizes = append(pageSizes, len(page.Items))

				for _, item := range page.Items {
					names = append(names, item.Name)
				}

				if page.NextCursor == nil {
					break
				}

				request.After = page.NextCursor
			}

			require.Equal(t, tt.wantPageSizes, pageSizes)
			require.Equal(t, paginationDataSourceNames, names)
		})
	}
}

func TestListDataSourcesPastTheEnd(t *testing.T) {
	client, closeServer := newPaginationDataSourceClient()
	defer closeServer()

	after := encodeCursor(99)

	page, err := client.ListDataSourcesPage(context.Background(), types.PageRequest{After: &after, Limit: 2})
	require.NoError(t, err)
	require.Empty(t, page.Items)
	require.Nil(t, page.NextCursor)
}

func TestListDataSourcesFollowsCursor(t *testing.T) {
	client, closeServer := newPaginationDataSourceClient()
	defer closeServer()

	var names []string

	for dataSource, err := range client.ListDataSources(context.Background()) {
		require.NoError(t, err)

		names = append(names, dataSource.Name)
	}

	require.Equal(t, paginationDataSourceNames, names)
}

var paginationDataSourceNames = []string{"orders-db", "customers-db", "payments-db", "inventory-db", "analytics-db"}

type listDataSourcesRequest struct {
	Variables struct {
		After *string `json:"after"`
		Limit *int    `json:"limit"`
	} `json:"variables"`
}

type dataSourceNode struct {
	Typename string `json:"__typename"`
	ID       string `json:"id"`
	Name     string `json:"name"`
}

type dataSourceEdge struct {
	Cursor string         `json:"cursor"`
	Node   dataSourceNode `json:"node"`
}

type dataSourceConnection struct {
	Typename string `json:"__typename"`
	PageInfo struct {
		HasNextPage bool `json:"hasNextPage"`
	} `json:"pageInfo"`
	Edges []dataSourceEdge `json:"edges"`
}

type listDataSourcesResponse struct {
	Data struct {
		DataSources dataSourceConnection `json:"dataSources"`
	} `json:"data"`
}

// newPaginationDataSourceClient returns a client backed by a fake server that lists paginationDataSourceNames.
func newPaginationDataSourceClient() (*services.DataSourceClient, func()) {
	server := httptest.NewServer(http.HandlerFunc(serveListDataSources))

	return services.NewDataSourceClient(graphql.NewClient(server.URL, server.Client())), server.Close
}

func serveListDataSources(w http.ResponseWriter, r *http.Request) {
	var request listDataSourcesRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	start, err := pageStart(request.Variables.After)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)

		return
	}

	body, err := json.Marshal(pageOf(start, request.Variables.Limit))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)

		return
	}

	w.Header().Set("Content-Type", "application/json")

	if _, err := w.Write(body); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// pageStart returns the index of the first item after the cursor.
func pageStart(after *string) (int, error) {
	if after == nil {
		return 0, nil
	}

	index, err := decodeCursor(*after)
	if err != nil {
		return 0, err
	}

	return index + 1, nil
}

func pageOf(start int, limit *int) listDataSourcesResponse {
	total := len(paginationDataSourceNames)
	start = min(start, total)

	end := total
	if limit != nil {
		end = min(total, start+*limit)
	}

	connection := dataSourceConnection{Typename: "DataSourceConnection", Edges: make([]dataSourceEdge, 0, end-start)}
	connection.PageInfo.HasNextPage = end < total

	for index := start; index < end; index++ {
		name := paginationDataSourceNames[index]
		connection.Edges = append(connection.Edges, dataSourceEdge{
			Cursor: encodeCursor(index),
			Node:   dataSourceNode{Typename: "DataSource", ID: name, Name: name},
		})
	}

	var response listDataSourcesResponse
	response.Data.DataSources = connection

	return response
}

// Cursors have the form "cursor-<index of the item>".
func encodeCursor(index int) string {
	return fmt.Sprintf("cursor-%d", index)
}

func decodeCursor(cursor string) (int, error) {
	index, err := strconv.Atoi(strings.TrimPrefix(cursor, "cursor-"))
	if err != nil {
		return 0, fmt.Errorf("invalid cursor %q: %w", cursor, err)
	}

	return index, nil
}
