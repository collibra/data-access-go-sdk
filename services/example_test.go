package services_test

import (
	"context"
	"fmt"

	"github.com/collibra/data-access-go-sdk/types"
)

// Walk the pages by hand: feed NextCursor back as PageRequest.After until it is nil.
func ExampleDataSourceClient_ListDataSourcesPage() {
	client, closeServer := newPaginationDataSourceClient()
	defer closeServer()

	ctx := context.Background()
	request := types.PageRequest{Limit: 2}

	for pageNumber := 1; ; pageNumber++ {
		page, err := client.ListDataSourcesPage(ctx, request)
		if err != nil {
			panic(err)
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

// ListDataSources follows NextCursor for you.
func ExampleDataSourceClient_ListDataSources() {
	client, closeServer := newPaginationDataSourceClient()
	defer closeServer()

	for dataSource, err := range client.ListDataSources(context.Background()) {
		if err != nil {
			panic(err)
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
