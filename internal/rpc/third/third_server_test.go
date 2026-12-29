package third

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/openimsdk/open-im-server/v3/pkg/authverify"
	"github.com/openimsdk/open-im-server/v3/pkg/common/servererrs"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/controller"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/open-im-server/v3/pkg/rpcli"
	"github.com/openimsdk/protocol/constant"
	"github.com/openimsdk/protocol/sdkws"
	pbthird "github.com/openimsdk/protocol/third"
	pbuser "github.com/openimsdk/protocol/user"
	"github.com/openimsdk/protocol/wrapperspb"
	"github.com/openimsdk/tools/db/pagination"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/mcontext"
	"github.com/openimsdk/tools/s3"
	"github.com/openimsdk/tools/s3/cont"
)

var errThirdStub = errors.New("dependency is down")

type thirdStubFailures map[string]error

type thirdStubDB struct {
	controller.ThirdDatabase
	fail thirdStubFailures

	logs       []*model.Log
	taken      func(id string) bool // log IDs reported as already used
	uploaded   []*model.Log
	uploads    int
	deleted    []string
	searchArgs []any
	fcm        []any
	badge      []any
}

func (d *thirdStubDB) GetLogs(_ context.Context, ids []string, _ string) ([]*model.Log, error) {
	var res []*model.Log
	for _, l := range d.logs {
		if slices.Contains(ids, l.LogID) {
			res = append(res, l)
		}
	}
	if d.taken != nil && len(ids) == 1 && d.taken(ids[0]) {
		res = append(res, &model.Log{LogID: ids[0]})
	}
	return res, d.fail["GetLogs"]
}

func (d *thirdStubDB) UploadLogs(_ context.Context, logs []*model.Log) error {
	d.uploads++
	if err := d.fail["UploadLogs"]; err != nil {
		return err
	}
	d.uploaded = append(d.uploaded, logs...)
	return nil
}

func (d *thirdStubDB) DeleteLogs(_ context.Context, ids []string, _ string) error {
	if err := d.fail["DeleteLogs"]; err != nil {
		return err
	}
	d.deleted = append(d.deleted, ids...)
	return nil
}

func (d *thirdStubDB) SearchLogs(_ context.Context, keyword string, start, end time.Time, p pagination.Pagination) (int64, []*model.Log, error) {
	d.searchArgs = []any{keyword, start.UnixMilli(), end.UnixMilli(), p.GetPageNumber(), p.GetShowNumber()}
	return int64(len(d.logs)) + 10, d.logs, d.fail["SearchLogs"]
}

func (d *thirdStubDB) FcmUpdateToken(_ context.Context, account string, platformID int, token string, expire int64) error {
	d.fcm = []any{account, platformID, token, expire}
	return d.fail["FcmUpdateToken"]
}

func (d *thirdStubDB) SetAppBadge(_ context.Context, userID string, value int) error {
	d.badge = []any{userID, value}
	return d.fail["SetAppBadge"]
}

type thirdStubS3DB struct {
	controller.S3Database
	fail thirdStubFailures

	upload     *cont.InitiateUploadResult
	sign       *s3.AuthSignResult
	completed  *cont.UploadResult
	stat       *s3.ObjectInfo
	form       *s3.FormData
	formArgs   []any
	uploadArgs []any
	signArgs   []any
	accessOpt  *s3.AccessURLOption
	saved      []*model.Object

	objects    []*model.Object // records which can expire
	findArgs   []any
	cacheClear []string
	steps      *[]string
}

func (d *thirdStubS3DB) PartLimit() (*s3.PartLimit, error) {
	return &s3.PartLimit{MinPartSize: 5, MaxPartSize: 50, MaxNumSize: 1000}, d.fail["PartLimit"]
}

func (d *thirdStubS3DB) PartSize(_ context.Context, size int64) (int64, error) {
	return size / 2, d.fail["PartSize"]
}

func (d *thirdStubS3DB) InitiateMultipartUpload(_ context.Context, hash string, size int64, expire time.Duration, maxParts int, contentType string) (*cont.InitiateUploadResult, error) {
	d.uploadArgs = []any{hash, size, expire, maxParts, contentType}
	return d.upload, d.fail["InitiateMultipartUpload"]
}

func (d *thirdStubS3DB) AuthSign(_ context.Context, uploadID string, parts []int) (*s3.AuthSignResult, error) {
	d.signArgs = []any{uploadID, parts}
	return d.sign, d.fail["AuthSign"]
}

func (d *thirdStubS3DB) CompleteMultipartUpload(context.Context, string, []string) (*cont.UploadResult, error) {
	return d.completed, d.fail["CompleteMultipartUpload"]
}

func (d *thirdStubS3DB) AccessURL(_ context.Context, name string, expire time.Duration, opt *s3.AccessURLOption) (time.Time, string, error) {
	d.accessOpt = opt
	return time.UnixMilli(expire.Milliseconds()), "signed:" + name, d.fail["AccessURL"]
}

func (d *thirdStubS3DB) SetObject(_ context.Context, o *model.Object) error {
	if err := d.fail["SetObject"]; err != nil {
		return err
	}
	d.saved = append(d.saved, o)
	return nil
}

func (d *thirdStubS3DB) StatObject(context.Context, string) (*s3.ObjectInfo, error) {
	return d.stat, d.fail["StatObject"]
}

func (d *thirdStubS3DB) FormData(_ context.Context, name string, size int64, contentType string, duration time.Duration) (*s3.FormData, error) {
	d.formArgs = []any{name, size, contentType, duration}
	return d.form, d.fail["FormData"]
}

func (d *thirdStubS3DB) FindExpirationObject(_ context.Context, engine string, before time.Time, groups []string, count int64) ([]*model.Object, error) {
	d.findArgs = []any{engine, before.UnixMilli(), groups, count}
	return slices.Clone(d.objects), d.fail["FindExpirationObject"]
}

func (d *thirdStubS3DB) DeleteSpecifiedData(_ context.Context, _ string, names []string) error {
	if err := d.fail["DeleteSpecifiedData"]; err != nil {
		return err
	}
	*d.steps = append(*d.steps, "record "+names[0])
	d.objects = slices.DeleteFunc(d.objects, func(o *model.Object) bool { return slices.Contains(names, o.Name) })
	return nil
}

func (d *thirdStubS3DB) DelS3Key(_ context.Context, _ string, keys ...string) error {
	d.cacheClear = append(d.cacheClear, keys...)
	return d.fail["DelS3Key"]
}

func (d *thirdStubS3DB) GetKeyCount(_ context.Context, _ string, key string) (int64, error) {
	var n int64
	for _, o := range d.objects {
		if o.Key == key {
			n++
		}
	}
	return n, d.fail["GetKeyCount"]
}

type thirdStubStore struct {
	s3.Interface
	fail  thirdStubFailures
	steps *[]string
}

func (s *thirdStubStore) DeleteObject(_ context.Context, key string) error {
	if err := s.fail["DeleteObject"]; err != nil {
		return err
	}
	*s.steps = append(*s.steps, "file "+key)
	return nil
}

type thirdStubUsers struct {
	pbuser.UserClient
	fail thirdStubFailures
}

func (u *thirdStubUsers) GetDesignateUsers(context.Context, *pbuser.GetDesignateUsersReq, ...grpc.CallOption) (*pbuser.GetDesignateUsersResp, error) {
	return &pbuser.GetDesignateUsersResp{UsersInfo: []*sdkws.UserInfo{{UserID: "alice", Nickname: "Alice"}}}, u.fail["GetDesignateUsers"]
}

type thirdHarness struct {
	*thirdServer
	db    *thirdStubDB
	s3db  *thirdStubS3DB
	fail  thirdStubFailures
	steps []string // physical deletions in order
}

const thirdExpire = 7 * 24 * time.Hour

func newThirdHarness() *thirdHarness {
	h := &thirdHarness{fail: thirdStubFailures{}}
	h.db = &thirdStubDB{fail: h.fail}
	h.s3db = &thirdStubS3DB{fail: h.fail, steps: &h.steps}
	conf := &Config{}
	conf.RpcConfig.Object.Enable = "minio"
	h.thirdServer = &thirdServer{
		thirdDatabase: h.db, s3dataBase: h.s3db, defaultExpire: thirdExpire, config: conf,
		s3: &thirdStubStore{fail: h.fail, steps: &h.steps}, userClient: &rpcli.UserClient{UserClient: &thirdStubUsers{fail: h.fail}},
	}
	return h
}

func thirdAs(userID string) context.Context {
	return authverify.WithIMAdminUserIDs(mcontext.WithOpUserIDContext(context.Background(), userID), []string{"imAdmin"})
}

// ---- upload names ----

func TestCheckUploadName(t *testing.T) {
	long := func(n int) string { return "alice/" + strings.Repeat("a", n-len("alice/")) }
	for _, tt := range []struct {
		label, user, name string
		want              errs.CodeError
	}{
		{"own folder", "alice", "alice/a.png", nil},
		{"longest name", "alice", long(1024), nil},
		{"one byte too long", "alice", long(1025), errs.ErrArgs},
		{"empty", "alice", "", errs.ErrArgs},
		{"blank", "imAdmin", "  ", errs.ErrArgs},
		{"leading slash", "alice", "/alice/a.png", errs.ErrArgs},
		{"invalid UTF-8", "alice", "alice/\xff", errs.ErrArgs},
		{"folder of another user", "alice", "bob/a.png", errs.ErrNoPermission},
		{"user ID is only a prefix", "alice", "alice2/a.png", errs.ErrNoPermission},
		{"no folder", "alice", "a.png", errs.ErrNoPermission},
		{"admin may use any folder", "imAdmin", "bob/a.png", nil},
		{"not logged in", "", "/a.png", errs.ErrArgs},
		{"not logged in, valid name", "", "a.png", errs.ErrNoPermission},
	} {
		t.Run(tt.label, func(t *testing.T) {
			err := newThirdHarness().checkUploadName(thirdAs(tt.user), tt.name)
			if tt.want == nil {
				require.NoError(t, err)
				return
			}
			require.True(t, tt.want.Is(err), "got %v", err)
		})
	}
}

// All three ways to create a file record must refuse the folder of another user.
func TestUpload_OnlyInOwnFolder(t *testing.T) {
	h := newThirdHarness()
	ctx := thirdAs("alice")
	_, err := h.InitiateMultipartUpload(ctx, &pbthird.InitiateMultipartUploadReq{Name: "bob/a.png"})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	_, err = h.CompleteMultipartUpload(ctx, &pbthird.CompleteMultipartUploadReq{Name: "bob/a.png"})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	_, err = h.InitiateFormData(ctx, &pbthird.InitiateFormDataReq{Name: "bob/a.png", Size: 1})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	_, err = h.CompleteFormData(ctx, &pbthird.CompleteFormDataReq{Id: thirdFormID(FormDataMate{Name: "bob/a.png"})})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Empty(t, h.s3db.saved)
	require.Nil(t, h.s3db.uploadArgs)
	require.Nil(t, h.s3db.formArgs)
}

// ---- multipart upload ----

func TestPartLimitAndPartSize(t *testing.T) {
	h := newThirdHarness()
	limit, err := h.PartLimit(thirdAs("alice"), &pbthird.PartLimitReq{})
	require.NoError(t, err)
	require.Equal(t, []int64{5, 50, 1000}, []int64{limit.MinPartSize, limit.MaxPartSize, int64(limit.MaxNumSize)})
	size, err := h.PartSize(thirdAs("alice"), &pbthird.PartSizeReq{Size: 100})
	require.NoError(t, err)
	require.EqualValues(t, 50, size.Size)

	h.fail["PartLimit"], h.fail["PartSize"] = errThirdStub, errThirdStub
	_, err = h.PartLimit(thirdAs("alice"), &pbthird.PartLimitReq{})
	require.ErrorIs(t, err, errThirdStub)
	_, err = h.PartSize(thirdAs("alice"), &pbthird.PartSizeReq{Size: 100})
	require.ErrorIs(t, err, errThirdStub)
}

func TestInitiateMultipartUpload(t *testing.T) {
	req := &pbthird.InitiateMultipartUploadReq{Name: "alice/a.png", Hash: "h", Size: 10, MaxParts: 2, ContentType: "image/png", Cause: "msg-picture", UrlPrefix: "http://api/object/"}
	h := newThirdHarness()
	h.s3db.upload = &cont.InitiateUploadResult{UploadID: "u1", PartSize: 5, Sign: &s3.AuthSignResult{
		URL: "http://s3", Query: url.Values{"q": {"1"}}, Header: http.Header{"H": {"2", "3"}},
		Parts: []s3.SignPart{{PartNumber: 1, URL: "p1", Query: url.Values{"pq": {"4"}}, Header: http.Header{"Ph": {"5"}}}, {PartNumber: 2, URL: "p2"}},
	}}
	resp, err := h.InitiateMultipartUpload(thirdAs("alice"), req)
	require.NoError(t, err)
	require.Equal(t, []any{"h", int64(10), thirdExpire, 2, "image/png"}, h.s3db.uploadArgs)
	require.Empty(t, resp.Url)
	require.Equal(t, "u1", resp.Upload.UploadID)
	require.EqualValues(t, 5, resp.Upload.PartSize)
	require.InDelta(t, time.Now().Add(thirdExpire).UnixMilli(), resp.Upload.ExpireTime, float64(time.Minute.Milliseconds()))
	require.Equal(t, &pbthird.AuthSignParts{
		Url: "http://s3", Query: []*pbthird.KeyValues{{Key: "q", Values: []string{"1"}}}, Header: []*pbthird.KeyValues{{Key: "H", Values: []string{"2", "3"}}},
		Parts: []*pbthird.SignPart{
			{PartNumber: 1, Url: "p1", Query: []*pbthird.KeyValues{{Key: "pq", Values: []string{"4"}}}, Header: []*pbthird.KeyValues{{Key: "Ph", Values: []string{"5"}}}},
			{PartNumber: 2, Url: "p2"},
		},
	}, resp.Upload.Sign)
	require.Empty(t, h.s3db.saved, "the record is written when the upload is complete")

	for _, sign := range []*s3.AuthSignResult{nil, {URL: "http://s3"}} {
		h.s3db.upload.Sign = sign
		resp, err = h.InitiateMultipartUpload(thirdAs("alice"), req)
		require.NoError(t, err)
		require.Nil(t, resp.Upload.Sign)
	}

	h.fail["InitiateMultipartUpload"] = errThirdStub
	_, err = h.InitiateMultipartUpload(thirdAs("alice"), req)
	require.ErrorIs(t, err, errThirdStub)
	require.Empty(t, h.s3db.saved)
}

// A file whose content is already stored is not uploaded again, only a new record is written.
func TestInitiateMultipartUpload_ExistingContent(t *testing.T) {
	req := &pbthird.InitiateMultipartUploadReq{Name: "alice/a.png", Hash: "h", Size: 10, ContentType: "image/png", Cause: "msg-picture", UrlPrefix: "http://api/object/"}
	h := newThirdHarness()
	h.fail["InitiateMultipartUpload"] = errs.Wrap(&cont.HashAlreadyExistsError{Object: &s3.ObjectInfo{Key: "hash/h", Size: 11}})
	resp, err := h.InitiateMultipartUpload(thirdAs("alice"), req)
	require.NoError(t, err)
	require.Nil(t, resp.Upload)
	require.Equal(t, "http://api/object/alice/a.png", resp.Url)
	require.Len(t, h.s3db.saved, 1)
	got := *h.s3db.saved[0]
	require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
	got.CreateTime = time.Time{}
	require.Equal(t, model.Object{Name: "alice/a.png", UserID: "alice", Hash: "h", Key: "hash/h", Size: 11, ContentType: "image/png", Group: "msg-picture"}, got)

	h.fail["SetObject"] = errThirdStub
	_, err = h.InitiateMultipartUpload(thirdAs("alice"), req)
	require.ErrorIs(t, err, errThirdStub)
}

func TestAuthSign(t *testing.T) {
	h := newThirdHarness()
	h.s3db.sign = &s3.AuthSignResult{URL: "http://s3", Query: url.Values{"q": {"1"}}, Header: http.Header{"H": {"2"}}, Parts: []s3.SignPart{{PartNumber: 3, URL: "p3", Query: url.Values{"a": {"b"}}}}}
	resp, err := h.AuthSign(thirdAs("alice"), &pbthird.AuthSignReq{UploadID: "u1", PartNumbers: []int32{3, 4}})
	require.NoError(t, err)
	require.Equal(t, []any{"u1", []int{3, 4}}, h.s3db.signArgs)
	require.Equal(t, &pbthird.AuthSignResp{
		Url: "http://s3", Query: []*pbthird.KeyValues{{Key: "q", Values: []string{"1"}}}, Header: []*pbthird.KeyValues{{Key: "H", Values: []string{"2"}}},
		Parts: []*pbthird.SignPart{{PartNumber: 3, Url: "p3", Query: []*pbthird.KeyValues{{Key: "a", Values: []string{"b"}}}}},
	}, resp)
	h.fail["AuthSign"] = errThirdStub
	_, err = h.AuthSign(thirdAs("alice"), &pbthird.AuthSignReq{UploadID: "u1"})
	require.ErrorIs(t, err, errThirdStub)
}

func TestCompleteMultipartUpload(t *testing.T) {
	req := &pbthird.CompleteMultipartUploadReq{UploadID: "e30=", Parts: []string{"e1"}, Name: "alice/a.png", ContentType: "image/png", Cause: "msg-picture", UrlPrefix: "http://api/object/"}
	h := newThirdHarness()
	h.s3db.completed = &cont.UploadResult{Hash: "h", Key: "hash/h", Size: 10}
	resp, err := h.CompleteMultipartUpload(thirdAs("alice"), req)
	require.NoError(t, err)
	require.Equal(t, "http://api/object/alice/a.png", resp.Url)
	require.Len(t, h.s3db.saved, 1)
	got := *h.s3db.saved[0]
	require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
	got.CreateTime = time.Time{}
	require.Equal(t, model.Object{Name: "alice/a.png", UserID: "alice", Hash: "h", Key: "hash/h", Size: 10, ContentType: "image/png", Group: "msg-picture"}, got)

	for _, method := range []string{"CompleteMultipartUpload", "SetObject"} {
		h = newThirdHarness()
		h.s3db.completed = &cont.UploadResult{}
		h.fail[method] = errThirdStub
		_, err = h.CompleteMultipartUpload(thirdAs("alice"), req)
		require.ErrorIs(t, err, errThirdStub, method)
		require.Empty(t, h.s3db.saved)
	}
}

// ---- access ----

func TestAccessURL(t *testing.T) {
	for _, tt := range []struct {
		name  string
		query map[string]string
		want  *s3.Image
		bad   bool
	}{
		{"plain", nil, nil, false},
		{"query without a type", map[string]string{"token": "x"}, nil, false},
		{"thumbnail", map[string]string{"type": "image", "format": "png", "width": "100", "height": "50"}, &s3.Image{Format: "png", Width: 100, Height: 50}, false},
		{"invalid size counts as unset", map[string]string{"type": "image", "width": "abc"}, &s3.Image{}, false},
		{"unknown type", map[string]string{"type": "video"}, nil, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newThirdHarness()
			resp, err := h.AccessURL(context.Background(), &pbthird.AccessURLReq{Name: "alice/a.png", Query: tt.query})
			if tt.bad {
				require.True(t, errs.ErrArgs.Is(err), "got %v", err)
				require.Nil(t, h.s3db.accessOpt)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "signed:alice/a.png", resp.Url)
			require.Equal(t, thirdExpire.Milliseconds(), resp.ExpireTime)
			require.Equal(t, tt.want, h.s3db.accessOpt.Image)
		})
	}
	h := newThirdHarness()
	h.fail["AccessURL"] = errs.ErrRecordNotFound.Wrap()
	_, err := h.AccessURL(context.Background(), &pbthird.AccessURLReq{Name: "missing"})
	require.True(t, errs.ErrRecordNotFound.Is(err), "got %v", err)
}

// ---- form upload ----

func thirdFormID(m FormDataMate) string {
	data, _ := json.Marshal(m)
	return base64.RawStdEncoding.EncodeToString(data)
}

func TestInitiateFormData(t *testing.T) {
	expires := time.UnixMilli(1700000000000)
	for _, tt := range []struct {
		name     string
		user     string
		req      *pbthird.InitiateFormDataReq
		key      string // regular expression
		duration time.Duration
	}{
		{"user", "alice", &pbthird.InitiateFormDataReq{Name: "alice/a.png"}, `^openim/direct/\d{8}/alice/[0-9a-f]{32}\.png$`, 10 * time.Minute},
		{"user cannot choose key and duration", "alice", &pbthird.InitiateFormDataReq{Name: "alice/a.png", Absolute: true, Millisecond: 1000}, `^openim/direct/\d{8}/alice/[0-9a-f]{32}\.png$`, 10 * time.Minute},
		{"admin", "imAdmin", &pbthird.InitiateFormDataReq{Name: "any/a.png"}, `^openim/direct/\d{8}/imAdmin/[0-9a-f]{32}\.png$`, 10 * time.Minute},
		{"admin chooses key and duration", "imAdmin", &pbthird.InitiateFormDataReq{Name: "any/a.png", Absolute: true, Millisecond: 1000}, `^any/a\.png$`, time.Second},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newThirdHarness()
			h.s3db.form = &s3.FormData{URL: "http://s3", File: "file", Header: http.Header{"H": {"1"}}, FormData: map[string]string{"k": "v"}, Expires: expires, SuccessCodes: []int{200, 204}}
			tt.req.Size, tt.req.ContentType, tt.req.Group = 7, "image/png", "avatar"
			resp, err := h.InitiateFormData(thirdAs(tt.user), tt.req)
			require.NoError(t, err)
			key := h.s3db.formArgs[0].(string)
			require.Regexp(t, regexp.MustCompile(tt.key), key)
			require.Equal(t, []any{key, int64(7), "image/png", tt.duration}, h.s3db.formArgs)
			require.Equal(t, thirdFormID(FormDataMate{Name: tt.req.Name, Size: 7, ContentType: "image/png", Group: "avatar", Key: key}), resp.Id)
			require.Equal(t, "http://s3", resp.Url)
			require.Equal(t, "file", resp.File)
			require.Equal(t, []*pbthird.KeyValues{{Key: "H", Values: []string{"1"}}}, resp.Header)
			require.Equal(t, map[string]string{"k": "v"}, resp.FormData)
			require.Equal(t, expires.UnixMilli(), resp.Expires)
			require.Equal(t, []int32{200, 204}, resp.SuccessCodes)
		})
	}
	h := newThirdHarness()
	for _, req := range []*pbthird.InitiateFormDataReq{{Size: 1}, {Name: "alice/a"}, {Name: "alice/a", Size: -1}} {
		_, err := h.InitiateFormData(thirdAs("alice"), req)
		require.True(t, errs.ErrArgs.Is(err), "got %v", err)
	}
	h.fail["FormData"] = errThirdStub
	_, err := h.InitiateFormData(thirdAs("alice"), &pbthird.InitiateFormDataReq{Name: "alice/a", Size: 1})
	require.ErrorIs(t, err, errThirdStub)
}

func TestCompleteFormData(t *testing.T) {
	const key = "openim/direct/20240101/alice/x.png"
	id := thirdFormID(FormDataMate{Name: "alice/a.png", Size: 7, ContentType: "image/png", Group: "avatar", Key: key})
	for _, size := range []int64{7, 0} { // some stores do not report a size
		h := newThirdHarness()
		h.s3db.stat = &s3.ObjectInfo{Key: key, Size: size, ETag: "e"}
		resp, err := h.CompleteFormData(thirdAs("alice"), &pbthird.CompleteFormDataReq{Id: id, UrlPrefix: "http://api/object/"})
		require.NoError(t, err)
		require.Equal(t, "http://api/object/alice/a.png", resp.Url)
		require.Len(t, h.s3db.saved, 1)
		got := *h.s3db.saved[0]
		require.WithinDuration(t, time.Now(), got.CreateTime, time.Minute)
		got.CreateTime = time.Time{}
		require.Equal(t, model.Object{Name: "alice/a.png", UserID: "alice", Hash: "etag_e", Key: key, Size: size, ContentType: "image/png", Group: "avatar"}, got)
	}

	h := newThirdHarness()
	h.s3db.stat = &s3.ObjectInfo{Key: key, Size: 8}
	_, err := h.CompleteFormData(thirdAs("alice"), &pbthird.CompleteFormDataReq{Id: id})
	require.True(t, servererrs.ErrData.Is(err), "another size than announced: got %v", err)
	for _, bad := range []string{"", "%%%", base64.RawStdEncoding.EncodeToString([]byte("not json"))} {
		_, err = h.CompleteFormData(thirdAs("alice"), &pbthird.CompleteFormDataReq{Id: bad})
		require.True(t, errs.ErrArgs.Is(err), "%q: got %v", bad, err)
	}
	require.Empty(t, h.s3db.saved)

	for _, method := range []string{"StatObject", "SetObject"} {
		h = newThirdHarness()
		h.s3db.stat = &s3.ObjectInfo{Key: key, Size: 7}
		h.fail[method] = errThirdStub
		_, err = h.CompleteFormData(thirdAs("alice"), &pbthird.CompleteFormDataReq{Id: id})
		require.ErrorIs(t, err, errThirdStub, method)
		require.Empty(t, h.s3db.saved)
	}
}

// The ID is plain base64 JSON, so a user can write one by hand.
func TestCompleteFormData_ChecksWhoOwnsTheKey(t *testing.T) {
	for _, tt := range []struct {
		user, key string
		ok        bool
	}{
		{"mallory", "openim/direct/20240101/mallory/x.pdf", true},
		{"mallory", "openim/direct/20240101/bob/secret.pdf", false},
		{"mallory", "openim/direct/20240101/mallory/../bob/secret.pdf", false},
		{"mallory", "openim/direct/20240101/mallory/bob/secret.pdf", false},
		{"mallory", "openim/direct/mallory/secret.pdf", false},
		{"mallory", "openim/data/hash/0123", false},
		{"mallory", "20240101/mallory/x.pdf", false},
		{"mallory", "", false},
		{"imAdmin", "any/key", true},
	} {
		h := newThirdHarness()
		h.s3db.stat = &s3.ObjectInfo{Key: tt.key, Size: 7}
		_, err := h.CompleteFormData(thirdAs(tt.user), &pbthird.CompleteFormDataReq{Id: thirdFormID(FormDataMate{Name: tt.user + "/x", Size: 7, Key: tt.key}), UrlPrefix: "/"})
		if tt.ok {
			require.NoError(t, err, tt.key)
			require.Equal(t, tt.key, h.s3db.saved[0].Key)
		} else {
			require.True(t, errs.ErrNoPermission.Is(err), "%s: got %v", tt.key, err)
			require.Empty(t, h.s3db.saved)
		}
	}
}

func TestFormData_InitiatedUploadCanBeCompleted(t *testing.T) {
	for _, user := range []string{"alice", "a-b_c.d", "imAdmin"} {
		h := newThirdHarness()
		h.s3db.form = &s3.FormData{}
		started, err := h.InitiateFormData(thirdAs(user), &pbthird.InitiateFormDataReq{Name: user + "/a.png", Size: 7})
		require.NoError(t, err)
		h.s3db.stat = &s3.ObjectInfo{Key: h.s3db.formArgs[0].(string), Size: 7}
		_, err = h.CompleteFormData(thirdAs(user), &pbthird.CompleteFormDataReq{Id: started.Id, UrlPrefix: "/"})
		require.NoError(t, err)
	}
}

// Completing a presigned upload deletes the file named in the ID.
func TestCompleteMultipartUpload_OnlyTemporaryFilesArePresigned(t *testing.T) {
	complete := func(id string) error {
		h := newThirdHarness()
		h.s3db.completed = &cont.UploadResult{Key: "hash/h"}
		_, err := h.CompleteMultipartUpload(thirdAs("mallory"), &pbthird.CompleteMultipartUploadReq{UploadID: id, Name: "mallory/x", UrlPrefix: "/"})
		return err
	}
	id := func(uploadType int, key string) string {
		return base64.StdEncoding.EncodeToString(fmt.Appendf(nil, `{"a":%d,"c":%q,"d":7,"e":"h"}`, uploadType, key))
	}
	require.NoError(t, complete(id(cont.UploadTypePresigned, "openim/temp/20240101/h_7_uuid.presigned")))
	require.NoError(t, complete(id(cont.UploadTypeMultipart, "openim/data/hash/h")))
	for _, key := range []string{"openim/direct/20240101/bob/secret.pdf", "openim/data/hash/h", "openim/temp/../direct/20240101/bob/secret.pdf", ""} {
		err := complete(id(cont.UploadTypePresigned, key))
		require.True(t, errs.ErrNoPermission.Is(err), "%s: got %v", key, err)
	}
	for _, bad := range []string{"%%%", base64.StdEncoding.EncodeToString([]byte("no json"))} {
		require.True(t, errs.ErrArgs.Is(complete(bad)))
	}
}

// ---- cleanup of outdated files ----

func TestDeleteOutdatedData(t *testing.T) {
	h := newThirdHarness()
	h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "k1"}, {Name: "bob/a", Key: "k1"}, {Name: "alice/b", Key: "k2"}}
	resp, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{ExpireTime: 1000, ObjectGroup: []string{"msg-file"}, Limit: 100})
	require.NoError(t, err)
	require.EqualValues(t, 3, resp.Count)
	require.Equal(t, []any{"minio", int64(1000), []string{"msg-file"}, int64(100)}, h.s3db.findArgs)
	require.Equal(t, []string{"record alice/a", "record bob/a", "file k1", "record alice/b", "file k2"}, h.steps,
		"content is deleted with the last record which uses it")
}

func TestDeleteOutdatedData_KeepsContentStillInUse(t *testing.T) {
	h := newThirdHarness()
	h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "k1"}}
	find := &thirdKeepRecord{thirdStubS3DB: h.s3db}
	h.s3dataBase = find
	resp, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 1})
	require.NoError(t, err)
	require.EqualValues(t, 1, resp.Count)
	require.Equal(t, []string{"record alice/a"}, h.steps)
}

// thirdKeepRecord reports one more record for each key, one which is not outdated.
type thirdKeepRecord struct{ *thirdStubS3DB }

func (*thirdKeepRecord) GetKeyCount(context.Context, string, string) (int64, error) { return 1, nil }

func TestDeleteOutdatedData_AdminOnlyAndEmpty(t *testing.T) {
	h := newThirdHarness()
	h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "k1"}}
	_, err := h.DeleteOutdatedData(thirdAs("alice"), &pbthird.DeleteOutdatedDataReq{Limit: 1})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Empty(t, h.steps)

	h.s3db.objects = nil
	resp, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 1})
	require.NoError(t, err)
	require.Zero(t, resp.Count)
}

func TestDeleteOutdatedData_Failure(t *testing.T) {
	for _, method := range []string{"FindExpirationObject", "DeleteSpecifiedData", "DelS3Key", "GetKeyCount"} {
		h := newThirdHarness()
		h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "k1"}, {Name: "alice/b", Key: "k2"}}
		h.fail[method] = errThirdStub
		_, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 1})
		require.ErrorIs(t, err, errThirdStub, method)
		require.NotContains(t, strings.Join(h.steps, ","), "file", "%s: content is not deleted", method)
	}
}

// The record is needed to find the content in the next run.
func TestDeleteOutdatedData_KeepsTheRecordWhenTheStoreFails(t *testing.T) {
	h := newThirdHarness()
	h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "k1"}, {Name: "bob/b", Key: "k2"}}
	h.fail["DeleteObject"] = errThirdStub
	_, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 2})
	require.ErrorIs(t, err, errThirdStub)
	require.Equal(t, []*model.Object{{Name: "alice/a", Key: "k1"}, {Name: "bob/b", Key: "k2"}}, h.s3db.saved, "one failure does not stop the others")

	h.s3db.objects = h.s3db.saved
	delete(h.fail, "DeleteObject")
	resp, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 2})
	require.NoError(t, err)
	require.EqualValues(t, 2, resp.Count)
	require.Equal(t, []string{"record alice/a", "record bob/b", "record alice/a", "file k1", "record bob/b", "file k2"}, h.steps)
}

// KNOWN ISSUE, current behavior. DelS3Key expects the key in the store, but gets the name of the record. If the file was
// looked up in the 12 hours before, a new upload of the same content is still answered with "already exists" although the
// content is gone. The cache must be cleared for "hash/h".
func TestKnownIssue_DeleteOutdatedDataClearsWrongCacheKey(t *testing.T) {
	h := newThirdHarness()
	h.s3db.objects = []*model.Object{{Name: "alice/a", Key: "hash/h"}}
	_, err := h.DeleteOutdatedData(thirdAs("imAdmin"), &pbthird.DeleteOutdatedDataReq{Limit: 1})
	require.NoError(t, err)
	require.Contains(t, h.steps, "file hash/h")
	require.Equal(t, []string{"alice/a"}, h.s3db.cacheClear)
}

// ---- logs ----

func TestUploadLogs(t *testing.T) {
	h := newThirdHarness()
	_, err := h.UploadLogs(thirdAs("alice"), &pbthird.UploadLogsReq{
		Platform: constant.IOSPlatformID, AppFramework: "flutter", Version: "3.8", Ex: "ex",
		FileURLs: []*pbthird.FileURL{{Filename: "a.log", URL: "http://a"}, {Filename: "b.log", URL: "http://b"}},
	})
	require.NoError(t, err)
	require.Len(t, h.db.uploaded, 2)
	require.NotEqual(t, h.db.uploaded[0].LogID, h.db.uploaded[1].LogID)
	for i, l := range h.db.uploaded {
		require.Regexp(t, `^[1-9]\d{9}$`, l.LogID)
		require.WithinDuration(t, time.Now(), l.CreateTime, time.Minute)
		got := *l
		got.LogID, got.CreateTime = "", time.Time{}
		require.Equal(t, model.Log{
			Platform: "IOS", UserID: "alice", Url: []string{"http://a", "http://b"}[i], FileName: []string{"a.log", "b.log"}[i],
			AppFramework: "flutter", Version: "3.8", Ex: "ex",
		}, got)
	}
}

func TestUploadLogs_IDCollision(t *testing.T) {
	req := &pbthird.UploadLogsReq{FileURLs: []*pbthird.FileURL{{Filename: "a.log"}}}
	h := newThirdHarness()
	tries := 0
	h.db.taken = func(string) bool { tries++; return tries < 20 }
	_, err := h.UploadLogs(thirdAs("alice"), req)
	require.NoError(t, err)
	require.Equal(t, 20, tries, "another ID is tried while the ID is in use")
	require.Len(t, h.db.uploaded, 1)

	h = newThirdHarness()
	h.db.taken = func(string) bool { return true }
	_, err = h.UploadLogs(thirdAs("alice"), req)
	require.True(t, servererrs.ErrData.Is(err), "got %v", err)
	require.Zero(t, h.db.uploads)
}

func TestUploadLogs_Failure(t *testing.T) {
	for _, method := range []string{"GetLogs", "UploadLogs"} {
		h := newThirdHarness()
		h.fail[method] = errThirdStub
		_, err := h.UploadLogs(thirdAs("alice"), &pbthird.UploadLogsReq{FileURLs: []*pbthird.FileURL{{Filename: "a.log"}}})
		require.ErrorIs(t, err, errThirdStub, method)
		require.Empty(t, h.db.uploaded)
	}
}

func TestDeleteLogs(t *testing.T) {
	for _, tt := range []struct {
		name string
		user string
		ids  []string
		fail string
		want func(error) bool
	}{
		{"all found", "imAdmin", []string{"1", "2"}, "", func(err error) bool { return err == nil }},
		{"repeated ID", "imAdmin", []string{"1", "1"}, "", func(err error) bool { return err == nil }},
		{"one is missing", "imAdmin", []string{"1", "9"}, "", errs.ErrRecordNotFound.Is},
		{"not an admin", "alice", []string{"1"}, "", errs.ErrNoPermission.Is},
		{"lookup fails", "imAdmin", []string{"1"}, "GetLogs", func(err error) bool { return errors.Is(err, errThirdStub) }},
		{"deletion fails", "imAdmin", []string{"1"}, "DeleteLogs", func(err error) bool { return errors.Is(err, errThirdStub) }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			h := newThirdHarness()
			h.db.logs = []*model.Log{{LogID: "1", UserID: "alice"}, {LogID: "2", UserID: "bob"}}
			if tt.fail != "" {
				h.fail[tt.fail] = errThirdStub
			}
			_, err := h.DeleteLogs(thirdAs(tt.user), &pbthird.DeleteLogsReq{LogIDs: tt.ids})
			require.True(t, tt.want(err), "got %v", err)
			if err != nil {
				require.Empty(t, h.db.deleted, "all or nothing")
				return
			}
			require.Equal(t, tt.ids, h.db.deleted)
		})
	}
}

func TestSearchLogs(t *testing.T) {
	page := &sdkws.RequestPagination{PageNumber: 2, ShowNumber: 20}
	h := newThirdHarness()
	created := time.UnixMilli(1700000000000)
	h.db.logs = []*model.Log{
		{LogID: "1", UserID: "alice", Platform: "IOS", Url: "http://a", FileName: "a.log", SystemType: "ios17", Version: "3.8", Ex: "ex", CreateTime: created},
		{LogID: "2", UserID: "deleted", CreateTime: created},
	}
	resp, err := h.SearchLogs(thirdAs("imAdmin"), &pbthird.SearchLogsReq{Keyword: "ali", StartTime: 5, EndTime: 5, Pagination: page})
	require.NoError(t, err)
	require.Equal(t, []any{"ali", int64(5), int64(5), int32(2), int32(20)}, h.db.searchArgs)
	require.EqualValues(t, 12, resp.Total, "the total of all pages")
	require.Equal(t, []*pbthird.LogInfo{
		{LogID: "1", UserID: "alice", Nickname: "Alice", Platform: "IOS", Url: "http://a", Filename: "a.log", SystemType: "ios17", Version: "3.8", Ex: "ex", CreateTime: created.UnixMilli()},
		{LogID: "2", UserID: "deleted", CreateTime: created.UnixMilli()},
	}, resp.LogsInfos)

	_, err = h.SearchLogs(thirdAs("imAdmin"), &pbthird.SearchLogsReq{Pagination: page})
	require.NoError(t, err)
	require.Equal(t, time.Date(2019, 1, 1, 0, 0, 0, 0, time.UTC).UnixMilli(), h.db.searchArgs[1], "without a range everything since 2019 is searched")
	require.InDelta(t, time.Now().UnixMilli(), h.db.searchArgs[2], float64(time.Minute.Milliseconds()))

	h.db.searchArgs = nil
	_, err = h.SearchLogs(thirdAs("imAdmin"), &pbthird.SearchLogsReq{StartTime: 6, EndTime: 5, Pagination: page})
	require.True(t, errs.ErrArgs.Is(err), "got %v", err)
	_, err = h.SearchLogs(thirdAs("alice"), &pbthird.SearchLogsReq{Pagination: page})
	require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
	require.Nil(t, h.db.searchArgs)

	for _, method := range []string{"SearchLogs", "GetDesignateUsers"} {
		h.fail = thirdStubFailures{method: errThirdStub}
		h.db.fail, h.userClient.UserClient.(*thirdStubUsers).fail = h.fail, h.fail
		_, err = h.SearchLogs(thirdAs("imAdmin"), &pbthird.SearchLogsReq{Pagination: page})
		require.ErrorIs(t, err, errThirdStub, method)
	}
}

// ---- push settings ----

func TestFcmTokenAndAppBadge(t *testing.T) {
	calls := map[string]func(ctx context.Context, h *thirdHarness) error{
		"FcmUpdateToken": func(ctx context.Context, h *thirdHarness) error {
			_, err := h.thirdServer.FcmUpdateToken(ctx, &pbthird.FcmUpdateTokenReq{Account: "alice", PlatformID: 2, FcmToken: "tok", ExpireTime: 99})
			return err
		},
		"SetAppBadge": func(ctx context.Context, h *thirdHarness) error {
			_, err := h.thirdServer.SetAppBadge(ctx, &pbthird.SetAppBadgeReq{UserID: "alice", AppUnreadCount: 3})
			return err
		},
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			for _, user := range []string{"bob", ""} {
				h := newThirdHarness()
				err := call(thirdAs(user), h)
				require.True(t, errs.ErrNoPermission.Is(err), "got %v", err)
				require.Nil(t, h.db.fcm)
				require.Nil(t, h.db.badge)
			}
			for _, user := range []string{"alice", "imAdmin"} {
				h := newThirdHarness()
				require.NoError(t, call(thirdAs(user), h))
				if name == "SetAppBadge" {
					require.Equal(t, []any{"alice", 3}, h.db.badge)
				} else {
					require.Equal(t, []any{"alice", 2, "tok", int64(99)}, h.db.fcm)
				}
				h.fail[name] = errThirdStub
				require.ErrorIs(t, call(thirdAs(user), h), errThirdStub)
			}
		})
	}
}

func TestThirdRequestCheck(t *testing.T) {
	fcm := func(platform int32, token, account string) *pbthird.FcmUpdateTokenReq {
		return &pbthird.FcmUpdateTokenReq{PlatformID: platform, FcmToken: token, Account: account}
	}
	for _, tt := range []struct {
		name string
		req  interface{ Check() error }
		ok   bool
	}{
		{"fcm lowest platform", fcm(constant.IOSPlatformID, "t", "a"), true},
		{"fcm highest platform", fcm(constant.BotPlatformID, "t", "a"), true},
		{"fcm platform too low", fcm(constant.IOSPlatformID-1, "t", "a"), false},
		{"fcm platform too high", fcm(constant.BotPlatformID+1, "t", "a"), false},
		{"fcm without token", fcm(1, "", "a"), false},
		{"fcm without account", fcm(1, "t", ""), false},
		{"badge without user", &pbthird.SetAppBadgeReq{}, false},
		{"cleanup", &pbthird.DeleteOutdatedDataReq{Limit: 1, ObjectGroup: []string{"a"}}, true},
		{"cleanup without limit", &pbthird.DeleteOutdatedDataReq{ObjectGroup: []string{"a"}}, false},
		{"cleanup without groups", &pbthird.DeleteOutdatedDataReq{Limit: 1}, false},
		{"upload without URL prefix", &pbthird.InitiateMultipartUploadReq{}, false},
		{"completion without URL prefix", &pbthird.CompleteMultipartUploadReq{}, false},
		{"form completion without URL prefix", &pbthird.CompleteFormDataReq{}, false},
	} {
		t.Run(tt.name, func(t *testing.T) { require.Equal(t, tt.ok, tt.req.Check() == nil) })
	}
}

// The push service adds new messages to this number.
func TestSetAppBadge_NegativeIsRefused(t *testing.T) {
	h := newThirdHarness()
	_, err := h.thirdServer.SetAppBadge(thirdAs("alice"), &pbthird.SetAppBadgeReq{UserID: "alice", AppUnreadCount: -1})
	require.True(t, errs.ErrArgs.Is(err), "got %v", err)
	require.Nil(t, h.db.badge)
	_, err = h.thirdServer.SetAppBadge(thirdAs("alice"), &pbthird.SetAppBadgeReq{UserID: "alice"})
	require.NoError(t, err)
	require.Equal(t, []any{"alice", 0}, h.db.badge)
}

func TestPutUpdate(t *testing.T) {
	update := map[string]any{}
	putUpdate(update, "missing", (*wrapperspb.StringValue)(nil))
	require.Empty(t, update)
	putUpdate(update, "empty", wrapperspb.String(""))
	putUpdate(update, "number", wrapperspb.Int32(3))
	require.Equal(t, map[string]any{"empty": "", "number": int32(3)}, update)
}
