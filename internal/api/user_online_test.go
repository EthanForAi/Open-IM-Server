package api

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/protocol/msggateway"
)

// apiGateway answers GetUsersOnlineStatus like one gateway node: users maps to platform and token pairs.
type apiGateway struct {
	grpc.ClientConnInterface
	users map[string][]*msggateway.GetUsersOnlineStatusResp_SuccessDetail
	err   error
}

func (g *apiGateway) Invoke(_ context.Context, _ string, args, reply any, _ ...grpc.CallOption) error {
	for _, u := range args.(*msggateway.GetUsersOnlineStatusReq).UserIDs {
		if d, ok := g.users[u]; ok {
			proto.Merge(reply.(proto.Message), &msggateway.GetUsersOnlineStatusResp{SuccessResult: []*msggateway.GetUsersOnlineStatusResp_SuccessResult{
				{UserID: u, Status: 1, DetailPlatformStatus: d}}})
		}
	}
	return g.err
}

func onlineOn(platform int32, token string) *msggateway.GetUsersOnlineStatusResp_SuccessDetail {
	return &msggateway.GetUsersOnlineStatusResp_SuccessDetail{PlatformID: platform, Token: token}
}

type gwUsers = map[string][]*msggateway.GetUsersOnlineStatusResp_SuccessDetail

const (
	onlinePath = "/user/get_users_online_status"
	detailPath = "/user/get_users_online_token_detail"
)

var onlineReq = apiJSON{"userIDs": []string{"alice", "bob", "nobody"}}

func TestOnlineStatus_CollectsAllGateways(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.gateways = []grpc.ClientConnInterface{
		&apiGateway{users: gwUsers{"alice": {onlineOn(1, "t1")}}},
		&apiGateway{err: errAPIDownstream},
		&apiGateway{users: gwUsers{"bob": {onlineOn(5, "t2")}}},
	}
	got := postAPI(t, r, "admin", onlinePath, onlineReq)
	require.Zero(t, got.ErrCode, got.raw)
	var data []*msggateway.GetUsersOnlineStatusResp_SuccessResult
	require.NoError(t, json.Unmarshal(got.Data, &data))
	require.Len(t, data, 3, "one entry per requested user, in order")
	assert.Equal(t, []string{"alice", "bob", "nobody"}, []string{data[0].UserID, data[1].UserID, data[2].UserID})
	assert.Equal(t, []int32{1, 1, 0}, []int32{data[0].Status, data[1].Status, data[2].Status})
	assert.EqualValues(t, 1, data[0].DetailPlatformStatus[0].PlatformID)
	assert.Empty(t, data[2].DetailPlatformStatus)
}

// KNOWN ISSUE, current behavior. The search for a user stops at the first gateway that knows it, so the devices
// connected to other gateways are missing from the answer. All of them should be listed, as the token detail does.
func TestKnownIssue_OnlineStatusShowsOneGatewayPerUser(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.gateways = []grpc.ClientConnInterface{
		&apiGateway{users: gwUsers{"alice": {onlineOn(1, "t1")}}}, &apiGateway{users: gwUsers{"alice": {onlineOn(5, "t2")}}},
	}
	var data []*msggateway.GetUsersOnlineStatusResp_SuccessResult
	require.NoError(t, json.Unmarshal(postAPI(t, r, "admin", onlinePath, onlineReq).Data, &data))
	assert.Len(t, data[0].DetailPlatformStatus, 1, "should be 2")
}

func TestOnlineStatus_Errors(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.gateways = []grpc.ClientConnInterface{&apiGateway{err: servererrs.ErrNoPermission.Wrap()}}
	assert.Equal(t, 1002, postAPI(t, r, "alice", onlinePath, onlineReq).ErrCode)
	assert.Equal(t, 1001, postAPI(t, r, "alice", detailPath, "x").ErrCode)
	reg.gwErr = errAPIDownstream
	assert.Equal(t, 500, postAPI(t, r, "admin", onlinePath, onlineReq).ErrCode)
	assert.Equal(t, 500, postAPI(t, r, "admin", detailPath, onlineReq).ErrCode)
}

// KNOWN ISSUE, current behavior. Malformed JSON is the caller's mistake and is 1001 on all other endpoints.
func TestKnownIssue_OnlineStatusReportsBadJSONAsServerError(t *testing.T) {
	r, _ := newAPIRouter(t, apiTestConfig())
	assert.Equal(t, 500, postAPI(t, r, "admin", onlinePath, "x").ErrCode)
}

func TestOnlineTokenDetail_GroupsTokensByPlatform(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.gateways = []grpc.ClientConnInterface{
		&apiGateway{users: gwUsers{"alice": {onlineOn(5, "t1"), onlineOn(5, "t2")}}},
		&apiGateway{users: gwUsers{"alice": {onlineOn(5, "t3"), onlineOn(1, "t4")}}},
		&apiGateway{err: errAPIDownstream},
	}
	var data []*msggateway.SingleDetail
	require.NoError(t, json.Unmarshal(postAPI(t, r, "admin", detailPath, onlineReq).Data, &data))
	require.Len(t, data, 1, "only online users are listed")
	assert.Equal(t, "alice", data[0].UserID)
	got := map[int32][]string{}
	for _, p := range data[0].SinglePlatformToken {
		got[p.PlatformID] = p.Token
		assert.EqualValues(t, len(p.Token), p.Total)
	}
	assert.Equal(t, map[int32][]string{5: {"t1", "t2", "t3"}, 1: {"t4"}}, got)
}

// KNOWN ISSUE, current behavior. A caller who is not an admin gets success with an empty list, which reads as
// "nobody is online". No token is revealed, but the answer should be 1002 as for get_users_online_status.
func TestKnownIssue_TokenDetailHidesThePermissionError(t *testing.T) {
	r, reg := newAPIRouter(t, apiTestConfig())
	reg.gateways = []grpc.ClientConnInterface{&apiGateway{err: servererrs.ErrNoPermission.Wrap()}}
	got := postAPI(t, r, "alice", detailPath, onlineReq)
	assert.Zero(t, got.ErrCode)
	assert.Contains(t, []string{"", "null"}, string(got.Data))
}
