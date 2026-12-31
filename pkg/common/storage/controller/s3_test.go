package controller

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/cache"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/database"
	"github.com/openimsdk/open-im-server/v3/pkg/common/storage/model"
	"github.com/openimsdk/tools/errs"
	"github.com/openimsdk/tools/s3"
	"github.com/openimsdk/tools/s3/cont"
)

const s3PartSize = 10

// objectStore is the vendor, its cache, the object table and the object cache in one.
type objectStore struct {
	s3.Interface
	database.ObjectInfo
	ctrlCalls
	ctrlLog
	objects map[string]*s3.ObjectInfo
	names   map[string]*model.Object
	access  *s3.AccessURLOption
}

type objectNameCache struct {
	cache.ObjectCache
	*objectStore
}

func (c objectNameCache) DelObjectName(engine string, names ...string) cache.ObjectCache {
	c.add("DelObjectName "+engine, names...)
	return c
}
func (c objectNameCache) ChainExecDel(ctx context.Context) error {
	return c.ctrlLog.ChainExecDel(ctx)
}
func (c objectNameCache) GetName(_ context.Context, _ string, name string) (*model.Object, error) {
	if obj, ok := c.names[name]; ok {
		return obj, nil
	}
	return nil, errs.ErrRecordNotFound.Wrap()
}

func (s *objectStore) Engine() string { return "fake" }
func (s *objectStore) PartLimit() (*s3.PartLimit, error) {
	return &s3.PartLimit{MaxPartSize: 7}, nil
}
func (s *objectStore) PartSize(_ context.Context, size int64) (int64, error) {
	return s3PartSize, nil
}
func (s *objectStore) IsNotFound(err error) bool { return errs.ErrRecordNotFound.Is(err) }
func (s *objectStore) GetKey(ctx context.Context, _ string, key string) (*s3.ObjectInfo, error) {
	return s.StatObject(ctx, key)
}
func (s *objectStore) DelS3Key(_ context.Context, engine string, keys ...string) error {
	return s.write("DelS3Key", engine, keys)
}
func (s *objectStore) StatObject(_ context.Context, name string) (*s3.ObjectInfo, error) {
	if s.failAt == "Stat" {
		return nil, errCtrl
	}
	for key, info := range s.objects {
		if strings.HasPrefix(name, key) {
			info.Key = name
			return info, nil
		}
	}
	return nil, errs.ErrRecordNotFound.Wrap()
}
func (s *objectStore) PresignedPutObject(_ context.Context, name string, expire time.Duration, opt *s3.PutOption) (*s3.PresignedPutResult, error) {
	return &s3.PresignedPutResult{URL: "put/" + name}, s.write("Presign", expire, opt.ContentType)
}
func (s *objectStore) InitiateMultipartUpload(_ context.Context, name string, opt *s3.PutOption) (*s3.InitiateMultipartUploadResult, error) {
	return &s3.InitiateMultipartUploadResult{UploadID: "vendor-id", Key: name}, s.write("Initiate", name, opt.ContentType)
}
func (s *objectStore) AuthSign(_ context.Context, uploadID, _ string, _ time.Duration, parts []int) (*s3.AuthSignResult, error) {
	res := &s3.AuthSignResult{}
	for _, n := range parts {
		res.Parts = append(res.Parts, s3.SignPart{PartNumber: n})
	}
	return res, s.write("AuthSign", uploadID, parts)
}
func (s *objectStore) CompleteMultipartUpload(_ context.Context, uploadID, name string, parts []s3.Part) (*s3.CompleteMultipartUploadResult, error) {
	return &s3.CompleteMultipartUploadResult{Key: name}, s.write("Complete", uploadID, parts)
}
func (s *objectStore) CopyObject(_ context.Context, _, dst string) (*s3.CopyObjectInfo, error) {
	return &s3.CopyObjectInfo{Key: dst, ETag: "etag"}, s.write("Copy", strings.HasPrefix(dst, "openim/temp/"))
}
func (s *objectStore) DeleteObject(_ context.Context, name string) error {
	return s.write("DeleteObject", strings.HasPrefix(name, "openim/temp/"))
}
func (s *objectStore) AccessURL(_ context.Context, name string, _ time.Duration, opt *s3.AccessURLOption) (string, error) {
	s.access = opt
	return "url/" + name, s.write("AccessURL")
}
func (s *objectStore) FormData(_ context.Context, name string, size int64, contentType string, d time.Duration) (*s3.FormData, error) {
	return &s3.FormData{URL: name}, s.write("FormData", name, size, contentType, d)
}
func (s *objectStore) SetObject(_ context.Context, obj *model.Object) error {
	return s.write("SetObject", obj.Engine, obj.Name)
}
func (s *objectStore) Delete(_ context.Context, engine string, names []string) error {
	return s.write("DeleteRows", engine, names)
}
func (s *objectStore) GetKeyCount(context.Context, string, string) (int64, error) { return 3, nil }
func (s *objectStore) FindExpirationObject(_ context.Context, engine string, _ time.Time, _ []string, count int64) ([]*model.Object, error) {
	return []*model.Object{{Engine: engine, Size: count}}, nil
}

func newObjectStore() (*objectStore, S3Database) {
	s := &objectStore{objects: map[string]*s3.ObjectInfo{}, names: map[string]*model.Object{}}
	return s, &s3Database{s3: cont.New(s, s), cache: objectNameCache{objectStore: s}, s3cache: s, db: s}
}

func partsHash(parts ...string) string {
	sum := md5.Sum([]byte(strings.Join(parts, ",")))
	return hex.EncodeToString(sum[:])
}

func TestS3_SmallFileUsesOneSignedUpload(t *testing.T) {
	s, db := newObjectStore()
	hash := partsHash("etag")
	up, err := db.InitiateMultipartUpload(ctx0, hash, s3PartSize, time.Minute, -1, "image/png")
	require.NoError(t, err)
	require.Len(t, up.Sign.Parts, 1)
	require.Contains(t, up.Sign.Parts[0].URL, hash)
	require.Equal(t, []string{"Presign 1m0s image/png"}, s.writes)

	s.objects["openim/temp/"] = &s3.ObjectInfo{Size: s3PartSize, ETag: "etag"}
	res, err := db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"etag"})
	require.NoError(t, err)
	require.Equal(t, &cont.UploadResult{Hash: hash, Size: s3PartSize, Key: "openim/data/hash/" + hash}, res)
	require.Equal(t, []string{"Copy true", "Copy false", "DelS3Key fake [openim/data/hash/" + hash + "]", "DeleteObject true", "DeleteObject true"}, s.writes[1:], "temporary objects are removed")

	_, err = db.AuthSign(ctx0, up.UploadID, []int{1})
	require.Error(t, err)
	s.objects["openim/temp/"].Size = s3PartSize - 1
	_, err = db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"etag"})
	require.ErrorContains(t, err, "size mismatching")
	s.objects["openim/temp/"] = &s3.ObjectInfo{Size: s3PartSize, ETag: "other"}
	_, err = db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"etag"})
	require.True(t, errs.ErrArgs.Is(err), "the uploaded content is not what was announced")
}

func TestS3_LargeFileIsUploadedInParts(t *testing.T) {
	s, db := newObjectStore()
	hash := partsHash("a", "b", "c")
	up, err := db.InitiateMultipartUpload(ctx0, hash, 2*s3PartSize+1, time.Minute, -1, "video/mp4")
	require.NoError(t, err)
	require.Len(t, up.Sign.Parts, 3)
	sign, err := db.AuthSign(ctx0, up.UploadID, []int{2, 3})
	require.NoError(t, err)
	require.Len(t, sign.Parts, 2)
	res, err := db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"a", "b", "c"})
	require.NoError(t, err)
	require.Equal(t, "openim/data/hash/"+hash, res.Key)
	require.Equal(t, []string{
		"Initiate openim/data/hash/" + hash + " video/mp4", "AuthSign vendor-id [1 2 3]", "AuthSign vendor-id [2 3]",
		"Complete vendor-id [{1 a} {2 b} {3 c}]", "DelS3Key fake [openim/data/hash/" + hash + "]",
	}, s.writes)

	_, err = db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"b", "a", "c"})
	require.ErrorContains(t, err, "md5 mismatching")
	s.failAt = "Complete"
	_, err = db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"a", "b", "c"})
	require.ErrorIs(t, err, errCtrl)
}

func TestS3_KnownContentIsNotUploadedAgain(t *testing.T) {
	s, db := newObjectStore()
	hash := partsHash("a", "b")
	up, err := db.InitiateMultipartUpload(ctx0, hash, 20, time.Minute, -1, "")
	require.NoError(t, err)
	s.objects["openim/data/hash/"] = &s3.ObjectInfo{Size: 20, ETag: "e"}
	_, err = db.InitiateMultipartUpload(ctx0, hash, 20, time.Minute, -1, "")
	var exists *cont.HashAlreadyExistsError
	require.True(t, errors.As(err, &exists))
	require.EqualValues(t, 20, exists.Object.Size)
	n := len(s.writes)
	res, err := db.CompleteMultipartUpload(ctx0, up.UploadID, []string{"a", "b"})
	require.NoError(t, err, "completing twice is harmless")
	require.EqualValues(t, 20, res.Size)
	require.Len(t, s.writes, n)
}

func TestS3_InitiateRejectsWrongInput(t *testing.T) {
	s, db := newObjectStore()
	for _, tt := range []struct {
		hash string
		size int64
	}{{partsHash("a"), -1}, {"", 5}, {"not hex", 5}, {"abcd", 5}} {
		_, err := db.InitiateMultipartUpload(ctx0, tt.hash, tt.size, time.Minute, -1, "")
		require.Error(t, err)
	}
	s.failAt = "Stat"
	_, err := db.InitiateMultipartUpload(ctx0, partsHash("a"), 5, time.Minute, -1, "")
	require.ErrorIs(t, err, errCtrl)
	require.Empty(t, s.writes)
	for _, id := range []string{"", "broken"} {
		_, err = db.CompleteMultipartUpload(ctx0, id, nil)
		require.Error(t, err)
		_, err = db.AuthSign(ctx0, id, nil)
		require.Error(t, err)
	}
}

func TestS3_SetObject(t *testing.T) {
	s, db := newObjectStore()
	require.NoError(t, db.SetObject(ctx0, &model.Object{Name: "u/a.png", Engine: "ignored"}))
	require.Equal(t, []string{"SetObject fake u/a.png"}, s.writes)
	require.Equal(t, []string{"DelObjectName fake u/a.png"}, s.deleted)
	s, db = newObjectStore()
	s.failAt = "SetObject"
	require.ErrorIs(t, db.SetObject(ctx0, &model.Object{Name: "a"}), errCtrl)
	require.Empty(t, s.deleted)
}

func TestS3_AccessURL(t *testing.T) {
	s, db := newObjectStore()
	s.names["u/a.png"] = &model.Object{Name: "u/a.png", Key: "hash-key", ContentType: "image/png"}
	expire, url, err := db.AccessURL(ctx0, "u/a.png", time.Hour, nil)
	require.NoError(t, err)
	require.Equal(t, "url/hash-key", url)
	require.WithinDuration(t, time.Now().Add(time.Hour), expire, time.Minute)
	require.Equal(t, &s3.AccessURLOption{ContentType: "image/png", Filename: "a.png"}, s.access)

	_, _, err = db.AccessURL(ctx0, "u/a.png", time.Hour, &s3.AccessURLOption{ContentType: "text/plain", Filename: "b"})
	require.NoError(t, err)
	require.Equal(t, &s3.AccessURLOption{ContentType: "text/plain", Filename: "b"}, s.access)
	_, _, err = db.AccessURL(ctx0, "missing", time.Hour, nil)
	require.True(t, errs.ErrRecordNotFound.Is(err))
	s.failAt = "AccessURL"
	_, _, err = db.AccessURL(ctx0, "u/a.png", time.Hour, nil)
	require.ErrorIs(t, err, errCtrl)
}

func TestS3_OtherOperations(t *testing.T) {
	s, db := newObjectStore()
	limit, err := db.PartLimit()
	require.NoError(t, err)
	require.EqualValues(t, 7, limit.MaxPartSize)
	size, err := db.PartSize(ctx0, 100)
	require.NoError(t, err)
	require.EqualValues(t, s3PartSize, size)
	form, err := db.FormData(ctx0, "n", 5, "t", time.Second)
	require.NoError(t, err)
	require.Equal(t, "n", form.URL)
	require.NoError(t, db.DeleteSpecifiedData(ctx0, "fake", []string{"a"}))
	require.NoError(t, db.DelS3Key(ctx0, "fake", "k"))
	require.Equal(t, []string{"FormData n 5 t 1s", "DeleteRows fake [a]", "DelS3Key fake [k]"}, s.writes)
	n, err := db.GetKeyCount(ctx0, "fake", "k")
	require.NoError(t, err)
	require.EqualValues(t, 3, n)
	old, err := db.FindExpirationObject(ctx0, "fake", time.Now(), nil, 4)
	require.NoError(t, err)
	require.Equal(t, []*model.Object{{Engine: "fake", Size: 4}}, old)
	_, err = db.StatObject(ctx0, "missing")
	require.True(t, errs.ErrRecordNotFound.Is(err))
}
