package msg

import (
	"context"
	"sort"
	"strings"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/util/conversationutil"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/utils/datautil"
)

// checkConversationAccess returns ErrNoPermission unless userID takes part in the conversation. Group conversations
// are also open to former members who kept the conversation, because they may read the history from before they left.
// The caller has to make sure that userID is the user who sent the request.
func (m *msgServer) checkConversationAccess(ctx context.Context, userID, conversationID string) error {
	if authverify.IsAdmin(ctx) {
		return nil
	}
	kind, id, _ := strings.Cut(conversationID, "_")
	switch kind {
	case "si", "sn":
		if isPairMember(userID, id) {
			return nil
		}
	case "sg", "g":
		return m.checkGroupConversationAccess(ctx, userID, id)
	case "n": // notifications of a single chat or of a group
		if isPairMember(userID, id) {
			return nil
		}
		return m.checkGroupConversationAccess(ctx, userID, id)
	}
	return errNoConversationAccess(userID, conversationID)
}

func (m *msgServer) checkGroupConversationAccess(ctx context.Context, userID, groupID string) error {
	// The member list is cached for all users, and the group service only gives it to members.
	members, err := m.GroupLocalCache.GetGroupMemberIDMap(authverify.WithTempAdmin(ctx), groupID)
	if err != nil {
		return err
	}
	if _, ok := members[userID]; ok {
		return nil
	}
	conversationID := conversationutil.GenGroupConversationID(groupID)
	if _, err := m.ConversationLocalCache.GetConversation(ctx, userID, conversationID); err != nil {
		if errs.ErrRecordNotFound.Is(err) {
			return errNoConversationAccess(userID, conversationID)
		}
		return err
	}
	return nil
}

// checkDeleteForEveryone returns ErrNoPermission unless userID may delete the messages for all participants. Both
// sides of a single chat may. In a group only the owner and admins may, and members for messages they sent.
// Without seqs the whole conversation is meant.
func (m *msgServer) checkDeleteForEveryone(ctx context.Context, userID, conversationID string, seqs []int64) error {
	if authverify.IsAdmin(ctx) {
		return nil
	}
	if err := m.checkConversationAccess(ctx, userID, conversationID); err != nil {
		return err
	}
	if conversationutil.IsNotificationConversationID(conversationID) {
		return errs.ErrNoPermission.WrapMsg("notifications can not be deleted for everyone", "conversationID", conversationID)
	}
	if !conversationutil.IsGroupConversationID(conversationID) {
		return nil
	}
	groupID := strings.TrimPrefix(conversationID, conversationutil.GenGroupConversationID(""))
	member, err := m.GroupLocalCache.GetGroupMember(authverify.WithTempAdmin(ctx), groupID, userID)
	if err != nil && !errs.ErrRecordNotFound.Is(err) {
		return err
	}
	if member == nil {
		return errNoConversationAccess(userID, conversationID)
	}
	if member.RoleLevel == constant.GroupOwner || member.RoleLevel == constant.GroupAdmin {
		return nil
	}
	if len(seqs) > 0 {
		_, _, msgs, err := m.MsgDatabase.GetMsgBySeqs(ctx, userID, conversationID, seqs)
		if err != nil {
			return err
		}
		own := make(map[int64]struct{}, len(msgs))
		for _, msg := range msgs {
			if msg.SendID == userID {
				own[msg.Seq] = struct{}{}
			}
		}
		if len(own) == len(datautil.Distinct(seqs)) {
			return nil
		}
	}
	return errs.ErrNoPermission.WrapMsg("only the group owner and admins can delete messages of others", "conversationID", conversationID, "userID", userID)
}

// isPairMember reports whether pair is made of userID and one other user, in the order used by conversation IDs.
// User IDs may contain the separator, so the pair can not simply be split.
func isPairMember(userID, pair string) bool {
	if userID == "" {
		return false
	}
	isPair := func(peerID string) bool {
		users := []string{userID, peerID}
		sort.Strings(users)
		return strings.Join(users, "_") == pair
	}
	if peerID, ok := strings.CutPrefix(pair, userID+"_"); ok && isPair(peerID) {
		return true
	}
	peerID, ok := strings.CutSuffix(pair, "_"+userID)
	return ok && isPair(peerID)
}

func errNoConversationAccess(userID, conversationID string) error {
	return errs.ErrNoPermission.WrapMsg("user is not in the conversation", "userID", userID, "conversationID", conversationID)
}
