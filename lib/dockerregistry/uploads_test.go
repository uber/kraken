// Copyright (c) 2016-2019 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package dockerregistry

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/docker/distribution/uuid"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/require"
	"github.com/uber-go/tally"
	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/dockerregistry/transfer"
	"github.com/uber/kraken/lib/store"
	mockblobclient "github.com/uber/kraken/mocks/origin/blobclient"
	"github.com/uber/kraken/origin/blobclient"
)

type uploadsTest struct {
	cas        *store.CAStore
	origin     *mockblobclient.MockClusterClient
	transferer *transfer.ReadWriteTransferer
	uploads    *casUploads
}

func newUploadsTest(t *testing.T) *uploadsTest {
	ctrl := gomock.NewController(t)
	cas, cleanup := store.CAStoreFixture()
	t.Cleanup(cleanup)
	origin := mockblobclient.NewMockClusterClient(ctrl)
	transferer := transfer.NewReadWriteTransferer(tally.NoopScope, nil, origin, cas)
	return &uploadsTest{cas, origin, transferer, newCASUploads(cas, transferer)}
}

func (u *uploadsTest) expectOriginStatNotFound(d core.Digest) {
	u.origin.EXPECT().Stat(gomock.Any(), d).Return(nil, blobclient.ErrBlobNotFound)
}

func (u *uploadsTest) requireBlobNotFound(t *testing.T, d core.Digest) {
	_, err := u.transferer.Stat("repo", d)
	require.Equal(t, transfer.ErrBlobNotFound, err)
}

// uploadThroughProxy runs upload while the origin upload is held, checks that
// blob stats do not report the blob before the origin answers, then lets the
// origin answer with originErr.
func (u *uploadsTest) uploadThroughProxy(
	t *testing.T, d core.Digest, originErr error, upload func() error) error {

	started := make(chan struct{})
	release := make(chan struct{})
	u.origin.EXPECT().UploadBlob(gomock.Any(), gomock.Any(), d, gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, string, core.Digest, io.ReadSeeker, uint64) error {
			close(started)
			<-release
			return originErr
		})

	errc := make(chan error, 1)
	go func() { errc <- upload() }()
	// Let the upload finish even if an assertion below fails.
	released := false
	defer func() {
		if !released {
			close(release)
			<-errc
		}
	}()
	select {
	case <-started:
	case err := <-errc:
		released = true
		t.Fatalf("upload returned before reaching the origin: %v", err)
	}
	u.expectOriginStatNotFound(d)
	u.requireBlobNotFound(t, d)
	released = true
	close(release)
	return <-errc
}

func TestCASUploadsPutBlobContentCachesBlobOnlyAfterOriginUpload(t *testing.T) {
	require := require.New(t)
	u := newUploadsTest(t)
	blob := core.NewBlobFixture()
	path := genBlobDataPath(blob.Digest.Hex())
	put := func() error { return u.uploads.putBlobContent(path, blob.Content) }

	err := u.uploadThroughProxy(t, blob.Digest, errors.New("origin unavailable"), put)
	require.Error(err)
	u.expectOriginStatNotFound(blob.Digest)
	u.requireBlobNotFound(t, blob.Digest)

	// A retried push uploads the blob again; once the origin has it, it is
	// served from the cache.
	require.NoError(u.uploadThroughProxy(t, blob.Digest, nil, put))
	bi, err := u.transferer.Stat("repo", blob.Digest)
	require.NoError(err)
	require.Equal(blob.Length(), bi.Size)
}

func TestCASUploadsMoveCachesBlobOnlyAfterOriginUpload(t *testing.T) {
	require := require.New(t)
	u := newUploadsTest(t)
	blob := core.NewBlobFixture()

	newUpload := func() string {
		upload := uuid.Generate().String()
		require.NoError(u.cas.CreateUploadFile(upload, 0))
		w, err := u.cas.GetUploadFileReadWriter(upload)
		require.NoError(err)
		_, err = w.Write(blob.Content)
		require.NoError(err)
		require.NoError(w.Close())
		return upload
	}
	move := func(upload string) func() error {
		return func() error {
			return u.uploads.move(genUploadDataPath(upload), genBlobDataPath(blob.Digest.Hex()))
		}
	}

	upload := newUpload()
	err := u.uploadThroughProxy(t, blob.Digest, errors.New("origin unavailable"), move(upload))
	require.Error(err)
	_, err = u.cas.GetUploadFileStat(upload)
	require.True(os.IsNotExist(err), "the upload file of a failed upload is removed")
	u.expectOriginStatNotFound(blob.Digest)
	u.requireBlobNotFound(t, blob.Digest)

	require.NoError(u.uploadThroughProxy(t, blob.Digest, nil, move(newUpload())))
	bi, err := u.transferer.Stat("repo", blob.Digest)
	require.NoError(err)
	require.Equal(blob.Length(), bi.Size)
}

func TestCASUploadsFailedUploadKeepsCachedBlob(t *testing.T) {
	require := require.New(t)
	u := newUploadsTest(t)
	blob := core.NewBlobFixture()
	require.NoError(u.cas.CreateCacheFile(blob.Digest.Hex(), bytes.NewReader(blob.Content)))

	u.origin.EXPECT().
		UploadBlob(gomock.Any(), gomock.Any(), blob.Digest, gomock.Any(), gomock.Any()).
		Return(errors.New("origin unavailable"))
	require.Error(u.uploads.putBlobContent(genBlobDataPath(blob.Digest.Hex()), blob.Content))

	_, err := u.cas.GetCacheFileStat(blob.Digest.Hex())
	require.False(os.IsNotExist(err), "a blob that was already cached must stay cached")
	require.NoError(err)
}

func TestCASUploadsMoveSucceedsWhenBlobIsAlreadyCached(t *testing.T) {
	require := require.New(t)
	u := newUploadsTest(t)
	blob := core.NewBlobFixture()

	upload := uuid.Generate().String()
	require.NoError(u.cas.CreateUploadFile(upload, 0))
	w, err := u.cas.GetUploadFileReadWriter(upload)
	require.NoError(err)
	_, err = w.Write(blob.Content)
	require.NoError(err)
	require.NoError(w.Close())

	// Another push cached the blob while this upload was in progress.
	u.origin.EXPECT().
		UploadBlob(gomock.Any(), gomock.Any(), blob.Digest, gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, string, core.Digest, io.ReadSeeker, uint64) error {
			return u.cas.CreateCacheFile(blob.Digest.Hex(), bytes.NewReader(blob.Content))
		})

	require.NoError(u.uploads.move(genUploadDataPath(upload), genBlobDataPath(blob.Digest.Hex())))
	_, err = u.cas.GetUploadFileStat(upload)
	require.True(os.IsNotExist(err), "the upload file is removed")
	_, err = u.cas.GetCacheFileStat(blob.Digest.Hex())
	require.NoError(err)
}
