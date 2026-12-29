package group

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/openimsdk/protocol/constant"
	pbconv "github.com/openimsdk/protocol/conversation"
	"github.com/openimsdk/protocol/msg"
	"github.com/openimsdk/protocol/sdkws"
	"github.com/openimsdk/protocol/user"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/mq/memamq"
	"github.com/openimsdk/tools/utils/datautil"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/config"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/common"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/common/webhook"
	"github.com/openimsdk/open-im-server/v3/pkg/notification"
	"github.com/openimsdk/open-im-server/v3/pkg/notification/common_user"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
)

const (
	envGroup = "g1"
	envAdmin = "imAdmin" // app administrator, not a member of any group

	codeInternal     = 500
	codeArgs         = 1001
	codeNoPermission = 1002
	codeDuplicateKey = 1003
	codeNotFound     = 1004
	codeUserNotFound = 1101
	codeGroupMissing = 1201
	codeGroupExists  = 1202
	codeDismissed    = 1204
	codeHandled      = 1206
	codeNetwork      = 90004
	codeData         = 90007
)

var errEnvDown = errors.New("dependency is down")

// envDB is an in-memory controller.GroupDatabase. Reads return copies, writes are all or nothing, as in the real one.
type envDB struct {
	controller.GroupDatabase
	groups   []*model.Group
	members  []*model.GroupMember
	requests []*model.GroupRequest

	fail   map[string]error // method name -> error to return
	failAt map[string]int   // method name -> fail only on this call (1-based)
	calls  map[string]int

	failCall int // fail the n-th call of all methods (1-based)
	total    int
	failed   string // the method that failed because of failCall

	writes []string // names of the successful write calls, in order

	groupIDTaken  bool // TakeGroup finds every id
	memberVersion map[string]*model.VersionLog
	joinVersion   map[string]*model.VersionLog
	memberLogs    map[string]*model.VersionLog
	joinLogs      map[string]*model.VersionLog
	logQueries    []envLogQuery
	hashDeleted   []string
	incrVersions  []string // "group/user/state"
	countBefore   []*time.Time
	handleResults []int
	countSince    int64
}

type envLogQuery struct {
	Key     string
	Version uint
	Limit   int
}

func (d *envDB) enter(name string) error {
	if d.calls == nil {
		d.calls = make(map[string]int)
	}
	d.calls[name]++
	d.total++
	if d.total == d.failCall {
		d.failed = name
		return errEnvDown
	}
	if at, ok := d.failAt[name]; ok && at != d.calls[name] {
		return nil
	}
	return d.fail[name]
}

func (d *envDB) wrote(name string) { d.writes = append(d.writes, name) }

func (d *envDB) group(groupID string) *model.Group {
	for _, g := range d.groups {
		if g.GroupID == groupID {
			return g
		}
	}
	return nil
}

func (d *envDB) member(groupID, userID string) *model.GroupMember {
	for _, m := range d.members {
		if m.GroupID == groupID && m.UserID == userID {
			return m
		}
	}
	return nil
}

func (d *envDB) request(groupID, userID string) *model.GroupRequest {
	for _, r := range d.requests {
		if r.GroupID == groupID && r.UserID == userID {
			return r
		}
	}
	return nil
}

func (d *envDB) userIDs(groupID string) []string {
	ids := []string{}
	for _, m := range d.members {
		if m.GroupID == groupID {
			ids = append(ids, m.UserID)
		}
	}
	return ids
}

func envClone[T any](v *T) *T {
	c := *v
	return &c
}

func (d *envDB) selectMembers(match func(m *model.GroupMember) bool) []*model.GroupMember {
	var res []*model.GroupMember
	for _, m := range d.members {
		if match(m) {
			res = append(res, envClone(m))
		}
	}
	return res
}

func (d *envDB) TakeGroup(_ context.Context, groupID string) (*model.Group, error) {
	if err := d.enter("TakeGroup"); err != nil {
		return nil, err
	}
	if g := d.group(groupID); g != nil {
		return envClone(g), nil
	}
	if d.groupIDTaken {
		return &model.Group{GroupID: groupID}, nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("group not found")
}

func (d *envDB) FindGroup(_ context.Context, groupIDs []string) ([]*model.Group, error) {
	if err := d.enter("FindGroup"); err != nil {
		return nil, err
	}
	var res []*model.Group
	for _, id := range groupIDs {
		if g := d.group(id); g != nil {
			res = append(res, envClone(g))
		}
	}
	return res, nil
}

func (d *envDB) SearchGroup(_ context.Context, keyword string, page pagination.Pagination) (int64, []*model.Group, error) {
	if err := d.enter("SearchGroup"); err != nil {
		return 0, nil, err
	}
	var res []*model.Group
	for _, g := range d.groups {
		if strings.Contains(g.GroupName, keyword) && g.Status != constant.GroupStatusDismissed {
			res = append(res, envClone(g))
		}
	}
	return int64(len(res)), datautil.SlicePaginate(res, page), nil
}

func (d *envDB) UpdateGroup(_ context.Context, groupID string, data map[string]any) error {
	if err := d.enter("UpdateGroup"); err != nil {
		return err
	}
	g := d.group(groupID)
	if g == nil {
		return errs.ErrRecordNotFound.WrapMsg("group not found")
	}
	for k, v := range data {
		switch k {
		case "status":
			g.Status = int32(v.(int))
		case "group_name":
			g.GroupName = v.(string)
		case "notification":
			g.Notification = v.(string)
		case "notification_user_id":
			g.NotificationUserID = v.(string)
		case "notification_update_time":
			g.NotificationUpdateTime = v.(time.Time)
		case "introduction":
			g.Introduction = v.(string)
		case "face_url":
			g.FaceURL = v.(string)
		case "need_verification":
			g.NeedVerification = v.(int32)
		case "look_member_info":
			g.LookMemberInfo = v.(int32)
		case "apply_member_friend":
			g.ApplyMemberFriend = v.(int32)
		case "ex":
			g.Ex = v.(string)
		default:
			return errors.New("unknown group column " + k)
		}
	}
	d.wrote("UpdateGroup")
	return nil
}

func (d *envDB) DismissGroup(_ context.Context, groupID string, deleteMember bool) error {
	if err := d.enter("DismissGroup"); err != nil {
		return err
	}
	d.group(groupID).Status = constant.GroupStatusDismissed
	if deleteMember {
		d.members = slices.DeleteFunc(d.members, func(m *model.GroupMember) bool { return m.GroupID == groupID })
	}
	d.wrote("DismissGroup")
	return nil
}

func (d *envDB) TakeGroupMember(_ context.Context, groupID, userID string) (*model.GroupMember, error) {
	if err := d.enter("TakeGroupMember"); err != nil {
		return nil, err
	}
	if m := d.member(groupID, userID); m != nil {
		return envClone(m), nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("member not found")
}

func (d *envDB) TakeGroupOwner(_ context.Context, groupID string) (*model.GroupMember, error) {
	if err := d.enter("TakeGroupOwner"); err != nil {
		return nil, err
	}
	for _, m := range d.members {
		if m.GroupID == groupID && m.RoleLevel == constant.GroupOwner {
			return envClone(m), nil
		}
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("owner not found")
}

func (d *envDB) FindGroupMembers(_ context.Context, groupID string, userIDs []string) ([]*model.GroupMember, error) {
	if err := d.enter("FindGroupMembers"); err != nil {
		return nil, err
	}
	return d.selectMembers(func(m *model.GroupMember) bool {
		return m.GroupID == groupID && slices.Contains(userIDs, m.UserID)
	}), nil
}

func (d *envDB) FindGroupMemberUser(_ context.Context, groupIDs []string, userID string) ([]*model.GroupMember, error) {
	if err := d.enter("FindGroupMemberUser"); err != nil {
		return nil, err
	}
	return d.selectMembers(func(m *model.GroupMember) bool {
		return m.UserID == userID && (len(groupIDs) == 0 || slices.Contains(groupIDs, m.GroupID))
	}), nil
}

func (d *envDB) FindGroupMemberRoleLevels(_ context.Context, groupID string, roles []int32) ([]*model.GroupMember, error) {
	if err := d.enter("FindGroupMemberRoleLevels"); err != nil {
		return nil, err
	}
	return d.selectMembers(func(m *model.GroupMember) bool {
		return m.GroupID == groupID && slices.Contains(roles, m.RoleLevel)
	}), nil
}

func (d *envDB) FindGroupMemberAll(_ context.Context, groupID string) ([]*model.GroupMember, error) {
	if err := d.enter("FindGroupMemberAll"); err != nil {
		return nil, err
	}
	return d.selectMembers(func(m *model.GroupMember) bool { return m.GroupID == groupID }), nil
}

func (d *envDB) FindGroupsOwner(_ context.Context, groupIDs []string) ([]*model.GroupMember, error) {
	if err := d.enter("FindGroupsOwner"); err != nil {
		return nil, err
	}
	return d.selectMembers(func(m *model.GroupMember) bool {
		return m.RoleLevel == constant.GroupOwner && slices.Contains(groupIDs, m.GroupID)
	}), nil
}

func (d *envDB) GetGroupRoleLevelMemberIDs(_ context.Context, groupID string, role int32) ([]string, error) {
	if err := d.enter("GetGroupRoleLevelMemberIDs"); err != nil {
		return nil, err
	}
	var ids []string
	for _, m := range d.members {
		if m.GroupID == groupID && m.RoleLevel == role {
			ids = append(ids, m.UserID)
		}
	}
	return ids, nil
}

func (d *envDB) FindGroupMemberUserID(_ context.Context, groupID string) ([]string, error) {
	if err := d.enter("FindGroupMemberUserID"); err != nil {
		return nil, err
	}
	return d.userIDs(groupID), nil
}

func (d *envDB) FindGroupMemberNum(_ context.Context, groupID string) (uint32, error) {
	if err := d.enter("FindGroupMemberNum"); err != nil {
		return 0, err
	}
	return uint32(len(d.userIDs(groupID))), nil
}

func (d *envDB) FindGroupMemberNums(_ context.Context, groupIDs []string) (map[string]uint32, error) {
	if err := d.enter("FindGroupMemberNums"); err != nil {
		return nil, err
	}
	res := make(map[string]uint32)
	for _, id := range groupIDs {
		res[id] = uint32(len(d.userIDs(id)))
	}
	return res, nil
}

func (d *envDB) MapGroupMemberNum(_ context.Context, groupIDs []string) (map[string]uint32, error) {
	if err := d.enter("MapGroupMemberNum"); err != nil {
		return nil, err
	}
	res := make(map[string]uint32)
	for _, id := range groupIDs {
		res[id] = uint32(len(d.userIDs(id)))
	}
	return res, nil
}

func (d *envDB) MapGroupMemberUserID(_ context.Context, groupIDs []string) (map[string]*common.GroupSimpleUserID, error) {
	if err := d.enter("MapGroupMemberUserID"); err != nil {
		return nil, err
	}
	res := make(map[string]*common.GroupSimpleUserID)
	for _, id := range groupIDs {
		if ids := d.userIDs(id); len(ids) > 0 {
			res[id] = &common.GroupSimpleUserID{Hash: 77, MemberNum: uint32(len(ids))}
		}
	}
	return res, nil
}

func (d *envDB) PageGetJoinGroup(_ context.Context, userID string, page pagination.Pagination) (int64, []*model.GroupMember, error) {
	if err := d.enter("PageGetJoinGroup"); err != nil {
		return 0, nil, err
	}
	all := d.selectMembers(func(m *model.GroupMember) bool { return m.UserID == userID })
	return int64(len(all)), datautil.SlicePaginate(all, page), nil
}

func (d *envDB) PageGetGroupMember(_ context.Context, groupID string, page pagination.Pagination) (int64, []*model.GroupMember, error) {
	if err := d.enter("PageGetGroupMember"); err != nil {
		return 0, nil, err
	}
	all := d.selectMembers(func(m *model.GroupMember) bool { return m.GroupID == groupID })
	return int64(len(all)), datautil.SlicePaginate(all, page), nil
}

// SearchGroupMember matches the stored nickname with a regular expression, as the MongoDB implementation does.
func (d *envDB) SearchGroupMember(_ context.Context, keyword, groupID string, page pagination.Pagination) (int64, []*model.GroupMember, error) {
	if err := d.enter("SearchGroupMember"); err != nil {
		return 0, nil, err
	}
	re, err := regexp.Compile(keyword)
	if err != nil {
		return 0, nil, err
	}
	all := d.selectMembers(func(m *model.GroupMember) bool { return m.GroupID == groupID && re.MatchString(m.Nickname) })
	return int64(len(all)), datautil.SlicePaginate(all, page), nil
}

func (d *envDB) CreateGroup(_ context.Context, groups []*model.Group, members []*model.GroupMember) error {
	if err := d.enter("CreateGroup"); err != nil {
		return err
	}
	for _, m := range members {
		if d.member(m.GroupID, m.UserID) != nil {
			return errs.ErrDuplicateKey.WrapMsg("member exists")
		}
	}
	for _, g := range groups {
		d.groups = append(d.groups, envClone(g))
	}
	for _, m := range members {
		d.members = append(d.members, envClone(m))
	}
	d.wrote("CreateGroup")
	return nil
}

func (d *envDB) DeleteGroupMember(ctx context.Context, groupID string, userIDs []string) error {
	if err := errors.Join(d.enter("DeleteGroupMember"), ctx.Err()); err != nil {
		return err
	}
	d.members = slices.DeleteFunc(d.members, func(m *model.GroupMember) bool {
		return m.GroupID == groupID && slices.Contains(userIDs, m.UserID)
	})
	d.wrote("DeleteGroupMember")
	return nil
}

func (d *envDB) TransferGroupOwner(_ context.Context, groupID, oldOwner, newOwner string, role int32) error {
	if err := d.enter("TransferGroupOwner"); err != nil {
		return err
	}
	d.member(groupID, oldOwner).RoleLevel = role
	d.member(groupID, newOwner).RoleLevel = constant.GroupOwner
	d.wrote("TransferGroupOwner")
	return nil
}

func (d *envDB) applyMember(groupID, userID string, data map[string]any) error {
	m := d.member(groupID, userID)
	if m == nil {
		return errs.ErrRecordNotFound.WrapMsg("member not found")
	}
	for k, v := range data {
		switch k {
		case "nickname":
			m.Nickname = v.(string)
		case "face_url":
			m.FaceURL = v.(string)
		case "role_level":
			m.RoleLevel = v.(int32)
		case "ex":
			m.Ex = v.(string)
		case "mute_end_time":
			m.MuteEndTime = v.(time.Time)
		default:
			return errors.New("unknown member column " + k)
		}
	}
	return nil
}

func (d *envDB) UpdateGroupMember(_ context.Context, groupID, userID string, data map[string]any) error {
	if err := d.enter("UpdateGroupMember"); err != nil {
		return err
	}
	if err := d.applyMember(groupID, userID, data); err != nil {
		return err
	}
	d.wrote("UpdateGroupMember")
	return nil
}

func (d *envDB) UpdateGroupMembers(_ context.Context, updates []*common.BatchUpdateGroupMember) error {
	if err := d.enter("UpdateGroupMembers"); err != nil {
		return err
	}
	for _, u := range updates {
		if err := d.applyMember(u.GroupID, u.UserID, u.Map); err != nil {
			return err
		}
	}
	d.wrote("UpdateGroupMembers")
	return nil
}

func (d *envDB) CreateGroupRequest(_ context.Context, requests []*model.GroupRequest) error {
	if err := d.enter("CreateGroupRequest"); err != nil {
		return err
	}
	for _, r := range requests {
		d.requests = slices.DeleteFunc(d.requests, func(o *model.GroupRequest) bool {
			return o.GroupID == r.GroupID && o.UserID == r.UserID
		})
		d.requests = append(d.requests, envClone(r))
	}
	d.wrote("CreateGroupRequest")
	return nil
}

func (d *envDB) TakeGroupRequest(_ context.Context, groupID, userID string) (*model.GroupRequest, error) {
	if err := d.enter("TakeGroupRequest"); err != nil {
		return nil, err
	}
	if r := d.request(groupID, userID); r != nil {
		return envClone(r), nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("request not found")
}

func (d *envDB) FindGroupRequests(_ context.Context, groupID string, userIDs []string) ([]*model.GroupRequest, error) {
	if err := d.enter("FindGroupRequests"); err != nil {
		return nil, err
	}
	var res []*model.GroupRequest
	for _, r := range d.requests {
		if r.GroupID == groupID && slices.Contains(userIDs, r.UserID) {
			res = append(res, envClone(r))
		}
	}
	return res, nil
}

func (d *envDB) pageRequests(handleResults []int, page pagination.Pagination, match func(r *model.GroupRequest) bool) (int64, []*model.GroupRequest, error) {
	d.handleResults = handleResults
	var res []*model.GroupRequest
	for _, r := range d.requests {
		if match(r) && (len(handleResults) == 0 || slices.Contains(handleResults, int(r.HandleResult))) {
			res = append(res, envClone(r))
		}
	}
	return int64(len(res)), datautil.SlicePaginate(res, page), nil
}

func (d *envDB) PageGroupRequest(_ context.Context, groupIDs []string, handleResults []int, page pagination.Pagination) (int64, []*model.GroupRequest, error) {
	if err := d.enter("PageGroupRequest"); err != nil {
		return 0, nil, err
	}
	return d.pageRequests(handleResults, page, func(r *model.GroupRequest) bool { return slices.Contains(groupIDs, r.GroupID) })
}

func (d *envDB) PageGroupRequestUser(_ context.Context, userID string, groupIDs []string, handleResults []int, page pagination.Pagination) (int64, []*model.GroupRequest, error) {
	if err := d.enter("PageGroupRequestUser"); err != nil {
		return 0, nil, err
	}
	return d.pageRequests(handleResults, page, func(r *model.GroupRequest) bool {
		return r.UserID == userID && (len(groupIDs) == 0 || slices.Contains(groupIDs, r.GroupID))
	})
}

func (d *envDB) FindUserManagedGroupID(_ context.Context, userID string) ([]string, error) {
	if err := d.enter("FindUserManagedGroupID"); err != nil {
		return nil, err
	}
	var ids []string
	for _, m := range d.members {
		if m.UserID == userID && m.RoleLevel >= constant.GroupAdmin {
			ids = append(ids, m.GroupID)
		}
	}
	return ids, nil
}

func (d *envDB) GetGroupApplicationUnhandledCount(_ context.Context, groupIDs []string, ts int64) (int64, error) {
	if err := d.enter("GetGroupApplicationUnhandledCount"); err != nil {
		return 0, err
	}
	d.countSince = ts
	var n int64
	for _, r := range d.requests {
		if r.HandleResult == 0 && slices.Contains(groupIDs, r.GroupID) && r.ReqTime.UnixMilli() > ts {
			n++
		}
	}
	return n, nil
}

func (d *envDB) HandlerGroupRequest(_ context.Context, groupID, userID, handledMsg string, result int32, member *model.GroupMember) error {
	if err := d.enter("HandlerGroupRequest"); err != nil {
		return err
	}
	r := d.request(groupID, userID)
	r.HandledMsg, r.HandleResult = handledMsg, result
	if member != nil {
		d.members = append(d.members, envClone(member))
	}
	d.wrote("HandlerGroupRequest")
	return nil
}

func (d *envDB) CountTotal(_ context.Context, before *time.Time) (int64, error) {
	if err := d.enter("CountTotal"); err != nil {
		return 0, err
	}
	d.countBefore = append(d.countBefore, before)
	if before == nil {
		return 10, nil
	}
	return 4, nil
}

func (d *envDB) CountRangeEverydayTotal(context.Context, time.Time, time.Time) (map[string]int64, error) {
	if err := d.enter("CountRangeEverydayTotal"); err != nil {
		return nil, err
	}
	return map[string]int64{"2026-01-01": 6}, nil
}

func (d *envDB) DeleteGroupMemberHash(_ context.Context, groupIDs []string) error {
	if err := d.enter("DeleteGroupMemberHash"); err != nil {
		return err
	}
	d.hashDeleted = append(d.hashDeleted, groupIDs...)
	return nil
}

func (d *envDB) MemberGroupIncrVersion(_ context.Context, groupID string, userIDs []string, state int32) error {
	if err := d.enter("MemberGroupIncrVersion"); err != nil {
		return err
	}
	for _, userID := range userIDs {
		d.incrVersions = append(d.incrVersions, groupID+"/"+userID)
		if state != model.VersionStateUpdate {
			return errors.New("unexpected version state")
		}
	}
	return nil
}

func envVersion(m map[string]*model.VersionLog, key string) (*model.VersionLog, error) {
	if v, ok := m[key]; ok {
		c := *v
		c.Logs = slices.Clone(v.Logs)
		return &c, nil
	}
	return nil, errs.ErrRecordNotFound.WrapMsg("version not found")
}

func (d *envDB) FindMaxGroupMemberVersionCache(_ context.Context, groupID string) (*model.VersionLog, error) {
	if err := d.enter("FindMaxGroupMemberVersionCache"); err != nil {
		return nil, err
	}
	return envVersion(d.memberVersion, groupID)
}

func (d *envDB) FindMaxJoinGroupVersionCache(_ context.Context, userID string) (*model.VersionLog, error) {
	if err := d.enter("FindMaxJoinGroupVersionCache"); err != nil {
		return nil, err
	}
	return envVersion(d.joinVersion, userID)
}

func (d *envDB) FindMemberIncrVersion(_ context.Context, groupID string, version uint, limit int) (*model.VersionLog, error) {
	if err := d.enter("FindMemberIncrVersion"); err != nil {
		return nil, err
	}
	d.logQueries = append(d.logQueries, envLogQuery{groupID, version, limit})
	return envVersion(d.memberLogs, groupID)
}

func (d *envDB) FindJoinIncrVersion(_ context.Context, userID string, version uint, limit int) (*model.VersionLog, error) {
	if err := d.enter("FindJoinIncrVersion"); err != nil {
		return nil, err
	}
	d.logQueries = append(d.logQueries, envLogQuery{userID, version, limit})
	return envVersion(d.joinLogs, userID)
}

func (d *envDB) FindJoinGroupID(_ context.Context, userID string) ([]string, error) {
	if err := d.enter("FindJoinGroupID"); err != nil {
		return nil, err
	}
	var ids []string
	for _, m := range d.members {
		if m.UserID == userID {
			ids = append(ids, m.GroupID)
		}
	}
	return ids, nil
}

type envUserRPC struct {
	user.UserClient
	users map[string]*sdkws.UserInfo
	err   error
}

func (u *envUserRPC) GetDesignateUsers(_ context.Context, in *user.GetDesignateUsersReq, _ ...grpc.CallOption) (*user.GetDesignateUsersResp, error) {
	if u.err != nil {
		return nil, u.err
	}
	resp := &user.GetDesignateUsersResp{}
	for _, id := range in.UserIDs {
		if info, ok := u.users[id]; ok {
			resp.UsersInfo = append(resp.UsersInfo, info)
		}
	}
	return resp, nil
}

type envMsgRPC struct {
	msg.MsgClient
	maxSeq    int64
	maxSeqErr error
	minSeqErr error
	minSeqs   map[string]int64 // user -> min seq
}

func (m *envMsgRPC) GetConversationMaxSeq(_ context.Context, in *msg.GetConversationMaxSeqReq, _ ...grpc.CallOption) (*msg.GetConversationMaxSeqResp, error) {
	if !strings.HasPrefix(in.ConversationID, "sg_") {
		return nil, errors.New("not a group conversation " + in.ConversationID)
	}
	return &msg.GetConversationMaxSeqResp{MaxSeq: m.maxSeq}, m.maxSeqErr
}

func (m *envMsgRPC) SetUserConversationsMinSeq(_ context.Context, in *msg.SetUserConversationsMinSeqReq, _ ...grpc.CallOption) (*msg.SetUserConversationsMinSeqResp, error) {
	if m.minSeqErr != nil {
		return nil, m.minSeqErr
	}
	for _, id := range in.UserIDs {
		m.minSeqs[id] = in.Seq
	}
	return &msg.SetUserConversationsMinSeqResp{}, nil
}

type envConvRPC struct {
	pbconv.ConversationClient
	maxSeqErr error
	createErr error
	setErr    error
	maxSeqs   map[string]int64 // user -> max seq
	onCreate  func()           // called when conversations are to be created
	created   []string
	marked    []string // users whose conversation was marked with the announcement
}

func (c *envConvRPC) SetConversationMaxSeq(ctx context.Context, in *pbconv.SetConversationMaxSeqReq, _ ...grpc.CallOption) (*pbconv.SetConversationMaxSeqResp, error) {
	if err := errors.Join(c.maxSeqErr, ctx.Err()); err != nil {
		return nil, err
	}
	for _, id := range in.OwnerUserID {
		c.maxSeqs[id] = in.MaxSeq
	}
	return &pbconv.SetConversationMaxSeqResp{}, nil
}

func (c *envConvRPC) CreateGroupChatConversations(_ context.Context, in *pbconv.CreateGroupChatConversationsReq, _ ...grpc.CallOption) (*pbconv.CreateGroupChatConversationsResp, error) {
	if c.onCreate != nil {
		c.onCreate()
	}
	if c.createErr != nil {
		return nil, c.createErr
	}
	c.created = append(c.created, in.UserIDs...)
	return &pbconv.CreateGroupChatConversationsResp{}, nil
}

func (c *envConvRPC) SetConversations(_ context.Context, in *pbconv.SetConversationsReq, _ ...grpc.CallOption) (*pbconv.SetConversationsResp, error) {
	if c.setErr != nil {
		return nil, c.setErr
	}
	if in.Conversation.GetGroupAtType().GetValue() == constant.GroupNotification {
		c.marked = append(c.marked, in.UserIDs...)
	}
	return &pbconv.SetConversationsResp{}, nil
}

// envNotice is one notification that reached the message service.
type envNotice struct {
	Type   int32
	RecvID string
	Data   *sdkws.MsgData
}

// decode reads the tips carried by the notification.
func (n envNotice) decode(t *testing.T, tips any) {
	t.Helper()
	var elem sdkws.NotificationElem
	require.NoError(t, json.Unmarshal(n.Data.Content, &elem))
	require.NoError(t, json.Unmarshal([]byte(elem.Detail), tips))
}

type groupEnv struct {
	t     *testing.T
	s     *groupServer
	db    *envDB
	users *envUserRPC
	msg   *envMsgRPC
	conv  *envConvRPC
	cfg   *Config
	hooks *envWebhooks

	queue *memamq.MemoryQueue
	gate  chan struct{}
	sent  []envNotice
}

// newGroupEnv creates group g1: owner; admin1, admin2; member1, member2. stranger1 and stranger2 are users outside it.
func newGroupEnv(t *testing.T) *groupEnv {
	e := &groupEnv{
		t:     t,
		db:    &envDB{fail: map[string]error{}, failAt: map[string]int{}},
		users: &envUserRPC{users: map[string]*sdkws.UserInfo{}},
		msg:   &envMsgRPC{maxSeq: 100, minSeqs: map[string]int64{}},
		conv:  &envConvRPC{maxSeqs: map[string]int64{}},
		cfg:   &Config{},
		queue: memamq.NewMemoryQueue(1, 4096),
	}
	e.cfg.Share.IMAdminUser.UserIDs = []string{envAdmin}
	for _, id := range []string{"owner", "admin1", "admin2", "member1", "member2", "stranger1", "stranger2", envAdmin} {
		e.addUser(id)
	}
	e.addGroup(envGroup, map[string]int32{
		"owner": constant.GroupOwner, "admin1": constant.GroupAdmin, "admin2": constant.GroupAdmin,
		"member1": constant.GroupOrdinaryUsers, "member2": constant.GroupOrdinaryUsers,
	})
	userClient := &rpcli.UserClient{UserClient: e.users}
	msgClient := &rpcli.MsgClient{MsgClient: e.msg}
	convClient := &rpcli.ConversationClient{ConversationClient: e.conv}
	hookQueue := memamq.NewMemoryQueue(1, 4096)
	e.s = &groupServer{
		db: e.db, config: e.cfg, userClient: userClient, msgClient: msgClient, conversationClient: convClient,
		adminUserIDs: []string{envAdmin}, webhookClient: webhook.NewWebhookClient("", hookQueue),
	}
	e.s.notification = &NotificationSender{
		db: e.db, config: e.cfg, msgClient: msgClient, conversationClient: convClient,
		getUsersInfo: func(ctx context.Context, ids []string) ([]common_user.CommonUser, error) {
			users, err := userClient.GetUsersInfo(ctx, ids)
			return datautil.Slice(users, func(u *sdkws.UserInfo) common_user.CommonUser { return u }), err
		},
		// One worker keeps the order. The worker is held until notices() is called, so nothing reads the tips
		// while the server is still filling them.
		NotificationSender: notification.NewNotificationSender(&config.Notification{}, notification.WithQueue(e.queue),
			notification.WithLocalSendMsg(func(_ context.Context, req *msg.SendMsgReq) (*msg.SendMsgResp, error) {
				e.sent = append(e.sent, envNotice{Type: req.MsgData.ContentType, RecvID: req.MsgData.RecvID, Data: req.MsgData})
				return &msg.SendMsgResp{}, nil
			})),
	}
	e.holdQueue()
	t.Cleanup(func() {
		close(e.gate)
		e.queue.Stop()
		hookQueue.Stop()
	})
	return e
}

func (e *groupEnv) holdQueue() {
	gate := make(chan struct{})
	e.gate = gate
	require.NoError(e.t, e.queue.Push(func() { <-gate }))
}

// notices returns the notifications sent since the last call.
func (e *groupEnv) notices() []envNotice {
	e.t.Helper()
	close(e.gate)
	done := make(chan []envNotice)
	require.NoError(e.t, e.queue.Push(func() {
		sent := e.sent
		e.sent = nil
		done <- sent
	}))
	sent := <-done
	e.holdQueue()
	return sent
}

// notice returns the only notification sent since the last call and decodes its tips.
func (e *groupEnv) notice(contentType int32, tips any) envNotice {
	e.t.Helper()
	sent := e.notices()
	require.Equal(e.t, []int32{contentType}, noticeTypes(sent))
	sent[0].decode(e.t, tips)
	return sent[0]
}

func noticeTypes(notices []envNotice) []int32 {
	types := []int32{}
	for _, n := range notices {
		types = append(types, n.Type)
	}
	return types
}

func noticeReceivers(notices []envNotice, contentType int32) []string {
	var ids []string
	for _, n := range notices {
		if n.Type == contentType {
			ids = append(ids, n.RecvID)
		}
	}
	return ids
}

func (e *groupEnv) addUser(id string) {
	e.users.users[id] = &sdkws.UserInfo{UserID: id, Nickname: "nick-" + id, FaceURL: "face-" + id, Ex: "ex-" + id}
}

// addGroup adds a group whose members did not set a group nickname, which is how members are stored when they join.
func (e *groupEnv) addGroup(groupID string, roles map[string]int32) {
	e.db.groups = append(e.db.groups, &model.Group{
		GroupID: groupID, GroupName: "name-" + groupID, GroupType: constant.WorkingGroup, CreateTime: time.UnixMilli(1000),
		CreatorUserID: "owner", Ex: "ex-" + groupID,
	})
	ids := datautil.Keys(roles)
	slices.SortFunc(ids, func(a, b string) int {
		if roles[a] != roles[b] {
			return int(roles[b] - roles[a])
		}
		return strings.Compare(a, b)
	})
	for _, id := range ids {
		e.db.members = append(e.db.members, &model.GroupMember{
			GroupID: groupID, UserID: id, RoleLevel: roles[id], JoinTime: time.UnixMilli(2000), MuteEndTime: time.UnixMilli(0),
			JoinSource: constant.JoinByInvitation, InviterUserID: "owner", OperatorUserID: "owner",
		})
	}
}

func (e *groupEnv) addRequest(userID string, r model.GroupRequest) {
	r.UserID, r.GroupID = userID, datautil.If(r.GroupID == "", envGroup, r.GroupID)
	if r.ReqTime.IsZero() {
		r.ReqTime = time.UnixMilli(5000)
	}
	r.HandledTime = time.UnixMilli(0)
	e.db.requests = append(e.db.requests, &r)
}

func (e *groupEnv) role(userID string) int32 {
	e.t.Helper()
	m := e.db.member(envGroup, userID)
	require.NotNil(e.t, m, "%s is not in the group", userID)
	return m.RoleLevel
}

// requireUntouched checks that a rejected request wrote nothing and notified nobody.
func (e *groupEnv) requireUntouched() {
	e.t.Helper()
	require.Empty(e.t, e.db.writes)
	require.Empty(e.t, e.notices())
	for userID, maxSeq := range e.conv.maxSeqs {
		require.Zero(e.t, maxSeq, "%s can't read new messages", userID) // 0 is no limit
	}
}

// asUser is the context of a request made by userID.
func asUser(userID string) context.Context {
	ctx := mcontext.SetOperationID(context.Background(), "op-1")
	ctx = authverify.WithIMAdminUserIDs(ctx, []string{envAdmin})
	return mcontext.WithOpUserIDContext(ctx, userID)
}

func requireEnvCode(t *testing.T, code int, err error) {
	t.Helper()
	require.Error(t, err)
	var codeErr errs.CodeError
	require.ErrorAs(t, errs.Unwrap(err), &codeErr, "no error code in %v", err)
	require.Equal(t, code, codeErr.Code(), "%v", err)
}

func envPage(number, show int32) *sdkws.RequestPagination {
	return &sdkws.RequestPagination{PageNumber: number, ShowNumber: show}
}

// envWebhooks is the business system that receives the webhooks.
type envWebhooks struct {
	mu        sync.Mutex
	responses map[string]string // command -> response body
	requests  map[string][]map[string]any
	queue     *memamq.MemoryQueue
}

// useWebhooks starts a webhook receiver which answers {} unless a response is given for the command.
func (e *groupEnv) useWebhooks(responses map[string]string) *envWebhooks {
	h := &envWebhooks{responses: responses, requests: map[string][]map[string]any{}, queue: memamq.NewMemoryQueue(1, 1024)}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var req map[string]any
		_ = json.Unmarshal(body, &req)
		command := strings.TrimPrefix(r.URL.Path, "/")
		h.mu.Lock()
		h.requests[command] = append(h.requests[command], req)
		h.mu.Unlock()
		resp, ok := h.responses[command]
		if !ok {
			resp = "{}"
		}
		_, _ = io.WriteString(w, resp)
	}))
	e.t.Cleanup(func() {
		h.queue.Stop()
		srv.Close()
	})
	e.s.webhookClient = webhook.NewWebhookClient(srv.URL, h.queue)
	e.hooks = h
	return h
}

// received returns the bodies posted for the command, after all queued webhooks were delivered.
func (h *envWebhooks) received(t *testing.T, command string) []map[string]any {
	t.Helper()
	done := make(chan struct{})
	require.NoError(t, h.queue.Push(func() { close(done) }))
	<-done
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.requests[command]
}

func envObjectID(n byte) primitive.ObjectID {
	return primitive.ObjectID{0: 1, 11: n}
}
