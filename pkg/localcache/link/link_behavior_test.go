package link

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
)

func linkKeys(m map[string]struct{}) []string { return slices.Sorted(maps.Keys(m)) }

func TestLink_DeleteFollowsLinksInBothDirections(t *testing.T) {
	for _, slots := range []int{1, 16} {
		l := New(slots)
		l.Link("a", "b", "c")
		l.Link("c", "d")
		l.Link("x", "y")
		assert.Equal(t, []string{"a", "b", "c", "d"}, linkKeys(l.Del("d")))
		assert.Equal(t, []string{"a"}, linkKeys(l.Del("a")), "the links are gone")
		assert.Equal(t, []string{"x", "y"}, linkKeys(l.Del("x")), "others are not affected")
	}
}

func TestLink_EdgeCases(t *testing.T) {
	l := New(4)
	l.Link("a")
	assert.Equal(t, []string{"a"}, linkKeys(l.Del("a")))
	l.Link("a", "a", "b")
	l.Link("b", "a") // a cycle
	assert.Equal(t, []string{"a", "b"}, linkKeys(l.Del("a")))
	assert.Panics(t, func() { New(0) })
}

func TestLink_ConcurrentUse(t *testing.T) {
	l := New(4)
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Go(func() {
			k := fmt.Sprint("k", i)
			l.Link(k, "shared")
			l.Del(k)
		})
	}
	wg.Wait()
	l.Del("shared")
	for _, s := range l.(*slot).slots {
		assert.Empty(t, s.data, "nothing is left behind")
	}
}
