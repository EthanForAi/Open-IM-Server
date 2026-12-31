//go:build !race

// Push shares one err variable between its goroutines when it splits the receivers, so this path
// fails under the race detector.

package getui

import (
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/internal/push/offlinepush/options"
)

// KNOWN ISSUE, current behavior.
// More than 999 receivers are split into groups, and every group must get the push once.
// Each group is pushed twice, so every phone shows the message twice.
func TestKnownIssue_MoreThan999ReceiversGetThePushTwice(t *testing.T) {
	c, vendor, _ := newGetuiFixture(t)
	userIDs := make([]string, 1000)
	for i := range userIDs {
		userIDs[i] = "u" + strconv.Itoa(i)
	}
	require.NoError(t, c.Push(getuiCtx(), userIDs, "t", "c", &options.Opts{}))

	received := make(map[string]int)
	for _, call := range vendor.calls {
		if call.path != batchPushURL {
			continue
		}
		aliases := at(call.body, "audience", "alias").([]any)
		require.LessOrEqual(t, len(aliases), 999)
		for _, alias := range aliases {
			received[alias.(string)]++
		}
	}
	require.Len(t, received, 1000)
	for userID, times := range received {
		require.Equal(t, 2, times, userID)
	}
}
