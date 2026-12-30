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
	tests := map[string]struct {
		fragments string
		want      []fragmentOverlap
	}{
		"fewer fields on the same type": {
			fragments: `
				fragment Short on AccessControl { __typename id name }
				fragment Long on AccessControl { id name category { id } }
				fragment Different on AccessControl { id state }
				fragment OtherType on User { id name }`,
			want: []fragmentOverlap{{"Short", "Long"}},
		},
		"different nested fields": {
			fragments: `
				fragment A on AccessControl { id category { id } }
				fragment B on AccessControl { id category { name } }`,
		},
		"fewer nested fields": {
			fragments: `
				fragment Short on AccessControl { category { id } }
				fragment Long on AccessControl { category { id name } }`,
			want: []fragmentOverlap{{"Short", "Long"}},
		},
		"same alias for another field": {
			fragments: `
				fragment A on Job { id: jobId }
				fragment B on Job { id status }`,
		},
		"body wrapped in an inline fragment on the same type": {
			fragments: `
				fragment Wrapped on JobConnection { ... on JobConnection { pageInfo { limit } edges { cursor } } }
				fragment Direct on JobConnection { pageInfo { limit } edges { cursor } }`,
			want: []fragmentOverlap{{"Wrapped", "Direct"}, {"Direct", "Wrapped"}},
		},
		"different fields in inline fragments on another type": {
			fragments: `
				fragment A on Item { ... on User { id } }
				fragment B on Item { ... on User { name } }`,
		},
	}

	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, test.want, findOverlaps(parseFragments(t, "test.graphql", test.fragments)))
		})
	}
}

func parseFragments(t *testing.T, name string, content string) ast.FragmentDefinitionList {
	t.Helper()

	document, err := parser.ParseQuery(&ast.Source{Name: name, Input: content})
	require.NoError(t, err)

	return document.Fragments
}

// findOverlaps compares the selected fields, also below the top level. It does not expand fragment spreads.
func findOverlaps(fragments ast.FragmentDefinitionList) []fragmentOverlap {
	var overlaps []fragmentOverlap

	for _, fragment := range fragments {
		fields := selectedFields(fragment.TypeCondition, fragment.SelectionSet)

		for _, other := range fragments {
			if fragment == other || fragment.TypeCondition != other.TypeCondition {
				continue
			}

			if selectedFields(other.TypeCondition, other.SelectionSet).covers(fields) {
				overlaps = append(overlaps, fragmentOverlap{fragment: fragment.Name, coveredBy: other.Name})
			}
		}
	}

	return overlaps
}

// fieldTree holds the selected fields, each with the fields selected below it.
type fieldTree map[string]fieldTree

// selectedFields returns the fields of a selection on typeName, which is empty when the type is not known.
// An inline fragment on that same type only wraps fields, so its fields count as selected directly.
func selectedFields(typeName string, selections ast.SelectionSet) fieldTree {
	fields := fieldTree{}

	for _, selection := range selections {
		switch s := selection.(type) {
		case *ast.Field:
			if s.Name != "__typename" {
				fields.add(s.Alias+": "+s.Name, selectedFields("", s.SelectionSet))
			}
		case *ast.FragmentSpread:
			fields.add("..."+s.Name, nil)
		case *ast.InlineFragment:
			nested := selectedFields(s.TypeCondition, s.SelectionSet)

			if s.TypeCondition == "" || s.TypeCondition == typeName {
				fields.merge(nested)
			} else {
				fields.add("... on "+s.TypeCondition, nested)
			}
		}
	}

	return fields
}

func (f fieldTree) add(name string, nested fieldTree) {
	if f[name] == nil {
		f[name] = fieldTree{}
	}

	f[name].merge(nested)
}

func (f fieldTree) merge(other fieldTree) {
	for name, nested := range other {
		f.add(name, nested)
	}
}

func (f fieldTree) covers(wanted fieldTree) bool {
	for name, nested := range wanted {
		own, ok := f[name]
		if !ok || !own.covers(nested) {
			return false
		}
	}

	return true
}
