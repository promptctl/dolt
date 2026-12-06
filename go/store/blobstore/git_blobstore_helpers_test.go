// Copyright 2026 Dolthub, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// NOTICE (Apache License 2.0, section 4(b)): this file was modified in 2026 by
// Brandon Fryslie for the links-issue-tracker (`lit`) project. It is not the
// upstream github.com/dolthub/dolt version. What changed, why, and what would
// let the change be dropped are recorded in the patch ledger that
// README.lit-fork.md at the root of this fork points to.

package blobstore

import (
	"bytes"
	"context"
	"io"
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	git "github.com/dolthub/dolt/go/store/blobstore/internal/git"
)

type fakeGitAPI struct {
	tryResolveRefCommit func(ctx context.Context, ref string) (git.OID, bool, error)
	listTreeRecursive   func(ctx context.Context, commit git.OID) ([]git.TreeEntry, error)
	blobReader          func(ctx context.Context, oid git.OID) (io.ReadCloser, error)
	fetchRef            func(ctx context.Context, remote string, srcRef string, dstRef string) error
	pushRefWithLease    func(ctx context.Context, remote string, srcRef string, dstRef string, expectedDstOID git.OID) error
}

func (f fakeGitAPI) TryResolveRefCommit(ctx context.Context, ref string) (git.OID, bool, error) {
	return f.tryResolveRefCommit(ctx, ref)
}
func (f fakeGitAPI) ResolveRefCommit(ctx context.Context, ref string) (git.OID, error) {
	panic("unexpected call")
}
func (f fakeGitAPI) ListTreeRecursive(ctx context.Context, commit git.OID) ([]git.TreeEntry, error) {
	if f.listTreeRecursive == nil {
		panic("unexpected call")
	}
	return f.listTreeRecursive(ctx, commit)
}
func (f fakeGitAPI) BlobReader(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
	return f.blobReader(ctx, oid)
}
func (f fakeGitAPI) HashObject(ctx context.Context, contents io.Reader) (git.OID, error) {
	panic("unexpected call")
}
func (f fakeGitAPI) WriteTree(ctx context.Context, entries []git.TreeEntry) (git.OID, error) {
	panic("unexpected call")
}
func (f fakeGitAPI) CommitTree(ctx context.Context, tree git.OID, parent *git.OID, message string, author *git.Identity) (git.OID, error) {
	panic("unexpected call")
}
func (f fakeGitAPI) RevListCount(ctx context.Context, oid git.OID, maxCount int) (int, error) {
	panic("unexpected call")
}
func (f fakeGitAPI) UpdateRefCAS(ctx context.Context, ref string, newOID git.OID, oldOID git.OID, msg string) error {
	panic("unexpected call")
}
func (f fakeGitAPI) UpdateRef(ctx context.Context, ref string, newOID git.OID, msg string) error {
	panic("unexpected call")
}
func (f fakeGitAPI) FetchRef(ctx context.Context, remote string, srcRef string, dstRef string) error {
	if f.fetchRef == nil {
		panic("unexpected call")
	}
	return f.fetchRef(ctx, remote, srcRef, dstRef)
}
func (f fakeGitAPI) PushRefWithLease(ctx context.Context, remote string, srcRef string, dstRef string, expectedDstOID git.OID) error {
	if f.pushRefWithLease == nil {
		panic("unexpected call")
	}
	return f.pushRefWithLease(ctx, remote, srcRef, dstRef, expectedDstOID)
}

func TestGitBlobstoreHelpers_validateChunkedParts(t *testing.T) {
	parts, err := validateChunkedParts([]git.TreeEntry{
		{Name: "0001", Type: git.ObjectTypeBlob, OID: "0123456789abcdef0123456789abcdef01234567", Size: 3},
		{Name: "0002", Type: git.ObjectTypeBlob, OID: "89abcdef0123456789abcdef0123456789abcdef", Size: 5},
	})
	require.NoError(t, err)
	require.Len(t, parts, 2)
	require.Equal(t, "0123456789abcdef0123456789abcdef01234567", parts[0].oidHex)
	require.Equal(t, uint64(3), parts[0].size)

	_, err = validateChunkedParts([]git.TreeEntry{{Name: "1", Type: git.ObjectTypeBlob, OID: "0123456789abcdef0123456789abcdef01234567"}})
	require.Error(t, err)
}

func TestGitBlobstoreHelpers_cachedParts(t *testing.T) {
	t.Run("blob", func(t *testing.T) {
		gbs := &GitBlobstore{
			cacheObjects: map[string]git.TreeEntry{"k": {OID: "89abcdef0123456789abcdef0123456789abcdef", Type: git.ObjectTypeBlob, Size: 123}},
		}
		_, parts, sz, err := gbs.cachedParts("k")
		require.NoError(t, err)
		require.Equal(t, uint64(123), sz)
		require.Equal(t, []chunkPartRef{{oidHex: "89abcdef0123456789abcdef0123456789abcdef", size: 123}}, parts)
	})

	t.Run("chunkedTree", func(t *testing.T) {
		gbs := &GitBlobstore{
			cacheObjects: map[string]git.TreeEntry{
				"k": {OID: "treeoid", Type: git.ObjectTypeTree},
			},
			cacheChildren: map[string][]git.TreeEntry{
				"k": {
					{Name: "0001", Type: git.ObjectTypeBlob, OID: "0123456789abcdef0123456789abcdef01234567", Size: 3},
					{Name: "0002", Type: git.ObjectTypeBlob, OID: "89abcdef0123456789abcdef0123456789abcdef", Size: 5},
				},
			},
		}
		_, parts, sz, err := gbs.cachedParts("k")
		require.NoError(t, err)
		require.Equal(t, uint64(8), sz)
		require.Len(t, parts, 2)
	})

	// A range is cut from an object's size in int64, so an object larger than
	// MaxInt64 is refused: a blob that size, or parts that add up past it.
	t.Run("tooBig", func(t *testing.T) {
		gbs := &GitBlobstore{
			cacheObjects: map[string]git.TreeEntry{
				"blob":    {OID: "89abcdef0123456789abcdef0123456789abcdef", Type: git.ObjectTypeBlob, Size: math.MaxInt64 + 1},
				"chunked": {OID: "treeoid", Type: git.ObjectTypeTree},
			},
			cacheChildren: map[string][]git.TreeEntry{
				"chunked": {
					{Name: "0001", Type: git.ObjectTypeBlob, OID: "0123456789abcdef0123456789abcdef01234567", Size: math.MaxInt64},
					{Name: "0002", Type: git.ObjectTypeBlob, OID: "89abcdef0123456789abcdef0123456789abcdef", Size: 1},
				},
			},
		}
		for _, key := range []string{"blob", "chunked"} {
			_, _, _, err := gbs.cachedParts(key)
			require.ErrorContains(t, err, "exceeds", key)
		}
	})

	t.Run("notFound", func(t *testing.T) {
		gbs := &GitBlobstore{cacheObjects: map[string]git.TreeEntry{}}
		_, _, _, err := gbs.cachedParts("missing")
		var nf NotFound
		require.ErrorAs(t, err, &nf)
		require.Equal(t, "missing", nf.Key)
	})
}

func TestGitBlobstoreHelpers_totalSize_overflowInt64(t *testing.T) {
	gbs := &GitBlobstore{
		cacheObjects: map[string]git.TreeEntry{
			// Together they exceed int64 max.
			"a": {OID: "a_oid", Type: git.ObjectTypeBlob, Size: math.MaxInt64},
			"b": {OID: "b_oid", Type: git.ObjectTypeBlob, Size: 1},
		},
	}
	_, err := gbs.totalSize([]string{"a", "b"})
	require.Error(t, err)
}

func TestConcatReadCloser(t *testing.T) {
	ctx := context.Background()
	closed := map[string]int{}
	opened := map[string]int{}

	mk := func(s string) io.ReadCloser {
		r := bytes.NewReader([]byte(s))
		return &trackedReadCloser{
			r: r,
			onClose: func() {
				closed[s]++
			},
		}
	}

	crc := &concatReadCloser{
		ctx:  ctx,
		keys: []string{"a", "b"},
		open: func(ctx context.Context, key string) (io.ReadCloser, error) {
			opened[key]++
			if key == "a" {
				return mk("hi"), nil
			}
			return mk("there"), nil
		},
	}

	out, err := io.ReadAll(crc)
	require.NoError(t, err)
	require.Equal(t, "hithere", string(out))
	require.NoError(t, crc.Close())
	require.Equal(t, 1, opened["a"])
	require.Equal(t, 1, opened["b"])
	require.Equal(t, 1, closed["hi"])
	require.Equal(t, 1, closed["there"])
}

func TestConcatReadCloser_CloseEarlyClosesCurrent(t *testing.T) {
	ctx := context.Background()
	closed := map[string]int{}
	opened := map[string]int{}

	mk := func(id string, s string) io.ReadCloser {
		r := bytes.NewReader([]byte(s))
		return &trackedReadCloser{
			r: r,
			onClose: func() {
				closed[id]++
			},
		}
	}

	crc := &concatReadCloser{
		ctx:  ctx,
		keys: []string{"a", "b"},
		open: func(ctx context.Context, key string) (io.ReadCloser, error) {
			opened[key]++
			if key == "a" {
				return mk("a", "hello"), nil
			}
			return mk("b", "world"), nil
		},
	}

	buf := make([]byte, 1)
	n, err := crc.Read(buf)
	require.Equal(t, 1, n)
	require.NoError(t, err)

	require.NoError(t, crc.Close())
	require.Equal(t, 1, opened["a"])
	require.Equal(t, 0, opened["b"], "expected not to open second reader when closing early")
	require.Equal(t, 1, closed["a"])
	require.Equal(t, 0, closed["b"])
}

type trackedReadCloser struct {
	r       io.Reader
	onClose func()
}

func (t *trackedReadCloser) Read(p []byte) (int, error) { return t.r.Read(p) }
func (t *trackedReadCloser) Close() error {
	if t.onClose != nil {
		t.onClose()
	}
	return nil
}
