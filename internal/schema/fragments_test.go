package schema_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/vektah/gqlparser/v2/ast"
	"github.com/vektah/gqlparser/v2/parser"
)

// fragmentOverlap is a fragment whose fields all appear in another fragment on the same type.
type fragmentOverlap struct {
	fragment  string
	coveredBy string
}

// allowedOverlaps lists the overlaps that are there on purpose, with the reason.
var allowedOverlaps = map[fragmentOverlap]string{
	{"AccessControlSummary", "AccessControl"}: "short form for nested access controls, the full fragment is expensive",
	{"GrantCategory", "GrantCategoryDetails"}: "short form for the category of an access control",
}

// The FilterCriteriaLevel fragments unroll a recursive type, so they all have the same fields.
const recursiveFragmentPrefix = "FilterCriteriaLevel"

// TestFragmentsAreReused fails when a fragment can be replaced by another one on the same type.
// Every fragment is a public Go type, so a duplicate adds a type that can't be removed later.
func TestFragmentsAreReused(t *testing.T) {
	files, err := filepath.Glob("queries/*.graphql")
	require.NoError(t, err)
	require.NotEmpty(t, files)

	var fragments ast.FragmentDefinitionList

	for _, file := range files {
		content, err := os.ReadFile(file)
		require.NoError(t, err)

		fragments = append(fragments, parseFragments(t, file, string(content))...)
	}

	found := map[fragmentOverlap]bool{}

	for _, overlap := range findOverlaps(fragments) {
		if strings.HasPrefix(overlap.fragment, recursiveFragmentPrefix) && strings.HasPrefix(overlap.coveredBy, recursiveFragmentPrefix) {
			continue
		}

		found[overlap] = true

		assert.Contains(t, allowedOverlaps, overlap, "all fields of fragment %s are also in %s: use %s instead", overlap.fragment, overlap.coveredBy, overlap.coveredBy)
	}

	for overlap := range allowedOverlaps {
		assert.True(t, found[overlap], "%s is no longer covered by %s: remove it from allowedOverlaps", overlap.fragment, overlap.coveredBy)
	}
}

func TestFindOverlaps(t *testing.T) {
	fragments := parseFragments(t, "test.graphql", `
		fragment Short on AccessControl { __typename id name }
		fragment Long on AccessControl { id name category { id } }
		fragment Different on AccessControl { id state }
		fragment OtherType on User { id name }
	`)

	assert.Equal(t, []fragmentOverlap{{"Short", "Long"}}, findOverlaps(fragments))
}

func parseFragments(t *testing.T, name string, content string) ast.FragmentDefinitionList {
	t.Helper()

	document, err := parser.ParseQuery(&ast.Source{Name: name, Input: content})
	require.NoError(t, err)

	return document.Fragments
}

// findOverlaps compares the top-level fields only, not what is selected below them.
func findOverlaps(fragments ast.FragmentDefinitionList) []fragmentOverlap {
	var overlaps []fragmentOverlap

	for _, fragment := range fragments {
		fields := topLevelFields(fragment)

		for _, other := range fragments {
			if fragment == other || fragment.TypeCondition != other.TypeCondition {
				continue
			}

			if containsAll(topLevelFields(other), fields) {
				overlaps = append(overlaps, fragmentOverlap{fragment: fragment.Name, coveredBy: other.Name})
			}
		}
	}

	return overlaps
}

func topLevelFields(fragment *ast.FragmentDefinition) map[string]bool {
	fields := map[string]bool{}

	for _, selection := range fragment.SelectionSet {
		switch s := selection.(type) {
		case *ast.Field:
			if s.Name != "__typename" {
				fields[s.Alias] = true
			}
		case *ast.FragmentSpread:
			fields["..."+s.Name] = true
		case *ast.InlineFragment:
			fields["... on "+s.TypeCondition] = true
		}
	}

	return fields
}

func containsAll(fields map[string]bool, wanted map[string]bool) bool {
	for field := range wanted {
		if !fields[field] {
			return false
		}
	}

	return true
}
