package dummy

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPush_DoesNothingAndNeverFails(t *testing.T) {
	d := NewClient()
	for range 2 {
		require.NoError(t, d.Push(context.Background(), []string{"alice"}, "t", "c", nil))
	}
	require.NoError(t, d.Push(context.Background(), nil, "", "", nil))
}
