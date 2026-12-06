package locate_test

import (
	"testing"

	loc "github.com/PlakarKorp/kloset/locate"
	"github.com/stretchr/testify/require"
)

func TestWithIgnoreTagExcludesTaggedItems(t *testing.T) {
	lo := loc.NewDefaultLocateOptions(loc.WithIgnoreTag("tmp"), loc.WithIgnoreTag("scratch"))
	require.Equal(t, []string{"tmp", "scratch"}, lo.Filters.IgnoreTags)

	tagged := loc.Item{Filters: loc.ItemFilters{Tags: []string{"prod", "scratch"}}}
	clean := loc.Item{Filters: loc.ItemFilters{Tags: []string{"prod"}}}

	require.False(t, lo.Matches(tagged))
	require.True(t, lo.Matches(clean))
}

func TestWithRootRequiresEveryRoot(t *testing.T) {
	lo := loc.NewDefaultLocateOptions(loc.WithRoot("/etc"), loc.WithRoot("/home"))
	require.Equal(t, []string{"/etc", "/home"}, lo.Filters.Roots)
	require.False(t, lo.Empty())

	both := loc.Item{Filters: loc.ItemFilters{Roots: []string{"/etc", "/home", "/var"}}}
	one := loc.Item{Filters: loc.ItemFilters{Roots: []string{"/etc"}}}

	require.True(t, lo.Matches(both))
	require.False(t, lo.Matches(one))
}
