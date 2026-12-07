package services_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"

	"github.com/Khan/genqlient/graphql"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

// exampleDataSourceNames are the data sources of the example server, in the order it lists them.
var exampleDataSourceNames = []string{"orders-db", "customers-db", "payments-db", "inventory-db", "analytics-db"}

// newExampleDataSourceClient starts an httptest server that answers ListDataSources queries from
// exampleDataSourceNames, and returns a DataSourceClient talking to it. Like the real server, it returns at
// most "limit" items per page, and the cursor of an edge ("cursor-<index>") selects the items after it.
func newExampleDataSourceClient() (*services.DataSourceClient, func()) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Variables struct {
				After *string `json:"after"`
				Limit *int    `json:"limit"`
			} `json:"variables"`
		}

		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		start := 0

		if request.Variables.After != nil {
			index, err := strconv.Atoi(strings.TrimPrefix(*request.Variables.After, "cursor-"))
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)

				return
			}

			start = index + 1
		}

		end := len(exampleDataSourceNames)
		if request.Variables.Limit != nil {
			end = min(end, start+*request.Variables.Limit)
		}

		edges := make([]map[string]any, 0, end-start)

		for index := start; index < end; index++ {
			name := exampleDataSourceNames[index]
			edges = append(edges, map[string]any{
				"cursor": fmt.Sprintf("cursor-%d", index),
				"node":   map[string]any{"__typename": "DataSource", "id": name, "name": name},
			})
		}

		response := map[string]any{"data": map[string]any{"dataSources": map[string]any{
			"__typename": "DataSourceConnection",
			"pageInfo":   map[string]any{"hasNextPage": end < len(exampleDataSourceNames)},
			"edges":      edges,
		}}}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(response)
	}))

	return services.NewDataSourceClient(graphql.NewClient(server.URL, server.Client())), server.Close
}

// Walk the pages of ListDataSourcesPage by hand. NextCursor, not the number of items, marks the last page:
// feed it back as PageRequest.After until it is nil.
func ExampleDataSourceClient_ListDataSourcesPage() {
	client, closeServer := newExampleDataSourceClient()
	defer closeServer()

	ctx := context.Background()
	request := types.PageRequest{Limit: 2}

	for pageNumber := 1; ; pageNumber++ {
		page, err := client.ListDataSourcesPage(ctx, request)
		if err != nil {
			fmt.Println("error:", err)

			return
		}

		for _, dataSource := range page.Items {
			fmt.Printf("page %d: %s\n", pageNumber, dataSource.Name)
		}

		if page.NextCursor == nil {
			break
		}

		request.After = page.NextCursor
	}

	// Output:
	// page 1: orders-db
	// page 1: customers-db
	// page 2: payments-db
	// page 2: inventory-db
	// page 3: analytics-db
}

// ListDataSources follows NextCursor for you and yields every data source of every page.
func ExampleDataSourceClient_ListDataSources() {
	client, closeServer := newExampleDataSourceClient()
	defer closeServer()

	for dataSource, err := range client.ListDataSources(context.Background()) {
		if err != nil {
			fmt.Println("error:", err)

			return
		}

		fmt.Println(dataSource.Name)
	}

	// Output:
	// orders-db
	// customers-db
	// payments-db
	// inventory-db
	// analytics-db
}
