package services_test

import (
	"iter"

	"github.com/stretchr/testify/suite"

	"github.com/collibra/data-access-go-sdk/types"
)

// maxPagesInTest guards against a page function that keeps returning a NextCursor.
const maxPagesInTest = 100

// assertPagesMatchIterator follows NextCursor through all pages of fetchPage and checks that
// every page respects limit and that, together, the pages return the same items as the iterator.
// Items are compared by key. The paged keys are returned in page order.
func assertPagesMatchIterator[T any, K comparable](s *suite.Suite, limit int, fetchPage func(after *string) (types.Page[T], error), all iter.Seq2[*T, error], key func(*T) K) []K {
	s.T().Helper()

	var iteratorKeys []K

	for item, err := range all {
		s.Require().NoError(err, "Error while iterating")

		iteratorKeys = append(iteratorKeys, key(item))
	}

	var (
		pagedKeys []K
		cursor    *string
		pageCount int
	)

	for {
		s.Require().Less(pageCount, maxPagesInTest, "Too many pages, NextCursor does not seem to advance")

		page, err := fetchPage(cursor)
		s.Require().NoError(err, "Error while fetching page %d", pageCount+1)
		s.Require().LessOrEqual(len(page.Items), limit, "Page %d exceeds the limit", pageCount+1)

		pageCount++

		for _, item := range page.Items {
			pagedKeys = append(pagedKeys, key(item))
		}

		if page.NextCursor == nil {
			break
		}

		cursor = page.NextCursor
	}

	s.ElementsMatch(iteratorKeys, pagedKeys, "Pages should return the same items as the iterator")

	if len(iteratorKeys) > limit {
		s.Greater(pageCount, 1, "Expected more than one page")
	}

	return pagedKeys
}
