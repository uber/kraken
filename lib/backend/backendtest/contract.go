// Copyright (c) 2026 Uber Technologies, Inc.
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

// Package backendtest provides reusable tests for the storage backend contract.
package backendtest

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/uber/kraken/core"
	"github.com/uber/kraken/lib/backend"
	"github.com/uber/kraken/lib/backend/backenderrors"
)

// RunBlobTests checks Stat and Download on a blob backend. Seed can be the
// client's Upload method or a separate writer for a read-only client.
func RunBlobTests(
	t *testing.T,
	client backend.Client,
	seed func(namespace, name string, src io.Reader) error) {

	t.Helper()
	blob := core.NewBlobFixture()
	namespace, name := core.NamespaceFixture(), blob.Digest.Hex()

	_, err := client.Stat(namespace, name)
	require.ErrorIs(t, err, backenderrors.ErrBlobNotFound)
	require.ErrorIs(t, client.Download(namespace, name, io.Discard), backenderrors.ErrBlobNotFound)
	require.NoError(t, seed(namespace, name, bytes.NewReader(blob.Content)))

	info, err := client.Stat(namespace, name)
	require.NoError(t, err)
	require.NotNil(t, info)
	require.Equal(t, int64(len(blob.Content)), info.Size)

	var downloaded bytes.Buffer
	require.NoError(t, client.Download(namespace, name, &downloaded))
	require.Equal(t, blob.Content, downloaded.Bytes())
}

// RunTagTests checks tag downloads and listing on an empty Docker tag backend.
// Seed writes fixtures into the same storage the client reads from.
func RunTagTests(
	t *testing.T,
	client backend.Client,
	seed func(namespace, name string, src io.Reader) error) {

	t.Helper()
	namespace := core.NamespaceFixture()
	repoTags := []string{"foo:v0", "foo:latest"}
	tags := append([]string{"bar:v0", "bar/baz:v0"}, repoTags...)
	digests := make(map[string]string, len(tags))
	for _, tag := range tags {
		digest := core.DigestFixture().String()
		require.NoError(t, seed(namespace, tag, strings.NewReader(digest)))
		digests[tag] = digest
	}

	for _, tag := range tags {
		var downloaded bytes.Buffer
		require.NoError(t, client.Download(namespace, tag, &downloaded))
		require.Equal(t, digests[tag], downloaded.String(), "tag %s", tag)
	}

	allTags, err := client.List("")
	require.NoError(t, err)
	require.NotNil(t, allTags)
	require.ElementsMatch(t, tags, allTags.Names)

	listed, err := client.List("foo")
	require.NoError(t, err)
	require.NotNil(t, listed)
	require.ElementsMatch(t, repoTags, listed.Names)
}
