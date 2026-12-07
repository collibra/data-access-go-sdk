package services_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/Khan/genqlient/graphql"

	"github.com/collibra/data-access-go-sdk/services"
	"github.com/collibra/data-access-go-sdk/types"
)

// exampleDataSourcePages are the canned pages of the example server, keyed by the cursor that selects them.
// The empty key is the first page.
var exampleDataSourcePages = map[string]struct {
	names []string
	next  string
}{
	"":         {names: []string{"orders-db", "customers-db"}, next: "cursor-2"},
	"cursor-2": {names: []string{"payments-db", "inventory-db"}, next: "cursor-3"},
	"cursor-3": {names: []string{"analytics-db"}},
}

// newExampleDataSourceClient starts an httptest server that answers ListDataSources queries with
// exampleDataSourcePages, and returns a DataSourceClient talking to it.
func newExampleDataSourceClient() (*services.DataSourceClient, func()) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct {
			Variables struct {
				After *string `json:"after"`
			} `json:"variables"`
		}

		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)

			return
		}

		var after string
		if request.Variables.After != nil {
			after = *request.Variables.After
		}

		canned := exampleDataSourcePages[after]
		edges := make([]map[string]any, 0, len(canned.names))

		for _, name := range canned.names {
			edges = append(edges, map[string]any{
				"cursor": "cursor-after-" + name,
				"node":   map[string]any{"__typename": "DataSource", "id": name, "name": name},
			})
		}

		// The cursor of the last edge becomes the NextCursor of the page, and selects the following page.
		if canned.next != "" {
			edges[len(edges)-1]["cursor"] = canned.next
		}

		response := map[string]any{"data": map[string]any{"dataSources": map[string]any{
			"__typename": "DataSourceConnection",
			"pageInfo":   map[string]any{"hasNextPage": canned.next != ""},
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
