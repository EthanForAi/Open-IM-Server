package grouphash

import (
	"context"
	"crypto/md5"
	"encoding/binary"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/protocol/group"
	"github.com/openimsdk/protocol/sdkws"
)

type hashGroup struct {
	group.GroupServer
	userIDs           []string
	members           []*sdkws.GroupMemberFullInfo
	idsErr, memberErr error
}

func (g hashGroup) GetGroupMemberUserIDs(_ context.Context, req *group.GetGroupMemberUserIDsReq) (*group.GetGroupMemberUserIDsResp, error) {
	if req.GroupID != "g1" {
		return nil, errors.New("wrong group")
	}
	return &group.GetGroupMemberUserIDsResp{UserIDs: append([]string(nil), g.userIDs...)}, g.idsErr
}

func (g hashGroup) GetGroupMembersInfo(_ context.Context, req *group.GetGroupMembersInfoReq) (*group.GetGroupMembersInfoResp, error) {
	if req.GroupID != "g1" || len(req.UserIDs) != len(g.userIDs) {
		return nil, errors.New("wrong request")
	}
	return &group.GetGroupMembersInfoResp{Members: g.members}, g.memberErr
}

type hashClient struct {
	group.GroupClient
	s hashGroup
}

func (c hashClient) GetGroupMemberUserIDs(ctx context.Context, in *group.GetGroupMemberUserIDsReq, _ ...grpc.CallOption) (*group.GetGroupMemberUserIDsResp, error) {
	return c.s.GetGroupMemberUserIDs(ctx, in)
}

func (c hashClient) GetGroupMembersInfo(ctx context.Context, in *group.GetGroupMembersInfoReq, _ ...grpc.CallOption) (*group.GetGroupMembersInfoResp, error) {
	return c.s.GetGroupMembersInfo(ctx, in)
}

func hashMember(userID, nickname string) *sdkws.GroupMemberFullInfo {
	return &sdkws.GroupMemberFullInfo{GroupID: "g1", UserID: userID, Nickname: nickname}
}

func groupHash(t *testing.T, g hashGroup) uint64 {
	t.Helper()
	fromServer, err := NewGroupHashFromGroupServer(g).GetGroupHash(context.Background(), "g1")
	require.NoError(t, err)
	fromClient, err := NewGroupHashFromGroupClient(hashClient{s: g}).GetGroupHash(context.Background(), "g1")
	require.NoError(t, err)
	require.Equal(t, fromServer, fromClient)
	return fromServer
}

// Clients calculate the same value from their local members, so the format must not change.
func wantHash(t *testing.T, members ...*sdkws.GroupMemberFullInfo) uint64 {
	t.Helper()
	data, err := json.Marshal(append([]*sdkws.GroupMemberFullInfo{}, members...))
	require.NoError(t, err)
	sum := md5.Sum(data)
	return binary.BigEndian.Uint64(sum[:])
}

func TestGetGroupHash(t *testing.T) {
	a, b := hashMember("a", "A"), hashMember("b", "B")
	base := wantHash(t, a, b)
	manager := hashMember("a", "A")
	manager.AppMangerLevel = 2
	for _, tt := range []struct {
		name string
		g    hashGroup
		same bool
	}{
		{"sorted", hashGroup{userIDs: []string{"a", "b"}, members: []*sdkws.GroupMemberFullInfo{a, b}}, true},
		{"other order", hashGroup{userIDs: []string{"b", "a"}, members: []*sdkws.GroupMemberFullInfo{b, a}}, true},
		{"app manager level does not count", hashGroup{userIDs: []string{"a", "b"}, members: []*sdkws.GroupMemberFullInfo{manager, b}}, true},
		{"member who has just left", hashGroup{userIDs: []string{"a", "b", "c"}, members: []*sdkws.GroupMemberFullInfo{a, b}}, true},
		{"new nickname", hashGroup{userIDs: []string{"a", "b"}, members: []*sdkws.GroupMemberFullInfo{a, hashMember("b", "B2")}}, false},
		{"one member less", hashGroup{userIDs: []string{"a"}, members: []*sdkws.GroupMemberFullInfo{a}}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.same {
				require.Equal(t, base, groupHash(t, tt.g))
			} else {
				require.NotEqual(t, base, groupHash(t, tt.g))
			}
		})
	}
	require.Equal(t, wantHash(t), groupHash(t, hashGroup{}), "no members")
}

func TestGetGroupHash_Failures(t *testing.T) {
	want := errors.New("group service is down")
	for _, g := range []hashGroup{{idsErr: want}, {userIDs: []string{"a"}, memberErr: want}} {
		for _, h := range []*GroupHash{NewGroupHashFromGroupServer(g), NewGroupHashFromGroupClient(hashClient{s: g})} {
			hash, err := h.GetGroupHash(context.Background(), "g1")
			require.ErrorIs(t, err, want)
			require.Zero(t, hash)
		}
	}
}
