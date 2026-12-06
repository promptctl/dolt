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

// NOTICE (Apache License 2.0, section 4(b)): this file is not part of upstream
// github.com/dolthub/dolt; it was added in 2026 by Brandon Fryslie for the
// links-issue-tracker (`lit`) project. What it adds, why, and what would let
// it be dropped are recorded in the patch ledger that README.lit-fork.md at
// the root of this fork points to.

package dbfactory

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	filelocks "github.com/dolthub/file-locks"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
	"github.com/dolthub/dolt/go/store/types"
)

// instanceRefs returns, by instance id, the refs each store instance owns in the cache repository
// |gitDir|: its remote-tracking ref and its owned local ref, both named by the instance's id. The
// shared last-known anchor belongs to no instance.
func instanceRefs(t *testing.T, gitDir string) map[string][]string {
	t.Helper()
	out, err := exec.Command("git", "-C", gitDir, "for-each-ref", "--format=%(refname)", "refs/dolt/remotes/", "refs/dolt/blobstore/").Output()
	require.NoError(t, err)
	refs := map[string][]string{}
	for _, ref := range strings.Fields(string(out)) {
		if id := path.Base(ref); id != "last" {
			refs[id] = append(refs[id], ref)
		}
	}
	return refs
}

type gitRemoteFixture struct {
	urlStr string
	params map[string]interface{}
	repo   string // the cache repository CreateDB opens for urlStr and params
}

func newGitRemoteFixture(t *testing.T, ctx context.Context) gitRemoteFixture {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(shortTempDir(t), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)
	f := gitRemoteFixture{
		urlStr: "git+file://" + filepath.ToSlash(remoteRepo.GitDir),
		params: map[string]interface{}{GitCacheRootParam: shortTempDir(t)},
	}
	u, err := earl.Parse(f.urlStr)
	require.NoError(t, err)
	f.repo, err = GitRemoteCacheKey(u, f.params)
	require.NoError(t, err)
	return f
}

func (f gitRemoteFixture) open(t *testing.T, ctx context.Context) (datas.Database, chunks.ChunkStore) {
	t.Helper()
	db, vrw, _, err := CreateDB(ctx, types.Format_DOLT, f.urlStr, f.params)
	require.NoError(t, err)
	return db, vrw.(*types.ValueStore).ChunkStore()
}

// Two holders of one remote, as two engines in one process are: closing one leaves the store open for
// the other, whose push still lands; closing the last tears the store down and deletes its refs.
func TestGitRemoteStoreLivesUntilItsLastHoldIsReleased(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)

	first, firstCS := f.open(t, ctx)
	commitOneChunk(t, ctx, firstCS)
	second, secondCS := f.open(t, ctx)
	before := instanceRefs(t, f.repo)
	require.Len(t, before, 1, "two opens of one remote share one store")

	require.NoError(t, first.Close())
	require.Equal(t, before, instanceRefs(t, f.repo), "a store another holder still holds keeps its refs")
	c := chunks.NewChunk([]byte("after the first holder left\n"))
	require.NoError(t, secondCS.Put(ctx, c, noAddrs))
	last, err := secondCS.Root(ctx)
	require.NoError(t, err)
	ok, err := secondCS.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok, "the remaining holder's push lands")

	require.NoError(t, second.Close())
	require.Empty(t, instanceRefs(t, f.repo), "the last release tears the store down")
}

// A teardown that fails reaches the holder whose release ran it.
func TestGitRemoteLastReleaseReturnsTheTeardownFailure(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)

	db, cs := f.open(t, ctx)
	commitOneChunk(t, ctx, cs)
	refs := instanceRefs(t, f.repo)
	require.Len(t, refs, 1)
	var owned string
	for _, rs := range refs {
		owned = rs[0]
	}
	// A stale lock on one of the instance's refs makes deleting it fail.
	lock := filepath.Join(f.repo, filepath.FromSlash(owned)+".lock")
	require.NoError(t, os.MkdirAll(filepath.Dir(lock), 0o755))
	require.NoError(t, os.WriteFile(lock, nil, 0o644))

	err := db.Close()
	require.Error(t, err, "the release that tears the store down returns what failed")
	require.Contains(t, err.Error(), path.Base(owned))
}

// Opens of one remote that miss the cache together build one store between them: the open that waits
// for the one ahead of it to finish takes a hold on the store that open built.
func TestConcurrentOpensOfOneRemoteBuildOneStore(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)
	// Give the remote a root, so reading it fetches into the reading store's own refs.
	seed, seedCS := f.open(t, ctx)
	commitOneChunk(t, ctx, seedCS)
	require.NoError(t, seed.Close())
	require.Empty(t, instanceRefs(t, f.repo))

	// Hold the cache repository's init lock so both opens get past the cache check and wait at it.
	hashDir := filepath.Dir(f.repo)
	require.NoError(t, os.MkdirAll(hashDir, 0o755))
	initLock, err := filelocks.New(filepath.Join(hashDir, "init.lock"))
	require.NoError(t, err)
	defer initLock.Close()
	require.NoError(t, initLock.Lock())

	var missed sync.WaitGroup
	missed.Add(2)
	prev := afterGitRemoteCacheMiss
	afterGitRemoteCacheMiss = missed.Done
	t.Cleanup(func() { afterGitRemoteCacheMiss = prev })

	dbs := make([]datas.Database, 2)
	errs := make([]error, 2)
	var opened sync.WaitGroup
	for i := range dbs {
		opened.Add(1)
		go func() {
			defer opened.Done()
			dbs[i], _, _, errs[i] = CreateDB(ctx, types.Format_DOLT, f.urlStr, f.params)
		}()
	}
	missed.Wait()
	require.NoError(t, initLock.Unlock())
	opened.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	for _, db := range dbs {
		_, err := datas.ChunkStoreFromDatabase(db).Root(ctx)
		require.NoError(t, err)
	}

	require.Len(t, instanceRefs(t, f.repo), 1, "both opens read through one store")
	require.NoError(t, dbs[0].Close())
	require.NoError(t, dbs[1].Close())
	require.Empty(t, instanceRefs(t, f.repo))
}

func noAddrs(chunks.Chunk) chunks.InsertAddrsCb {
	return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
}

// A collector of a git remote swaps its table set through the hold it opened, as a GC that built the
// reachable set elsewhere does: the replacement is the whole table set every later open of the remote
// reads, and it still serves the root.
func TestAHoldReplacesItsRemotesTableFiles(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)
	db, cs := f.open(t, ctx)
	commitOneChunk(t, ctx, cs)
	root, err := cs.Root(ctx)
	require.NoError(t, err)

	rootChunk := chunks.NewChunk([]byte("hello\n"))
	require.Equal(t, root, rootChunk.Hash())
	// The replacement holds a chunk the pushed table does not, so it is a different file.
	name, table, splitOffset, err := nbs.WriteChunks([]chunks.Chunk{rootChunk, chunks.NewChunk([]byte("collected\n"))})
	require.NoError(t, err)
	pending, err := cs.(chunks.TableFileStore).WriteTableFile(ctx, name, splitOffset, 2, nil, func() (io.ReadCloser, uint64, error) {
		return io.NopCloser(bytes.NewReader(table)), uint64(len(table)), nil
	})
	require.NoError(t, err)
	replacer, ok := cs.(interface {
		ReplaceTableFiles(context.Context, map[hash.Hash]uint32) error
	})
	require.True(t, ok, "a git remote's hold replaces its table files: got %T", cs)
	require.NoError(t, replacer.ReplaceTableFiles(ctx, map[hash.Hash]uint32{hash.Parse(name): 2}))
	require.NoError(t, pending.Close())
	require.NoError(t, db.Close())

	reopened, reopenedCS := f.open(t, ctx)
	defer func() { require.NoError(t, reopened.Close()) }()
	sources, err := reopenedCS.(chunks.TableFileStore).Sources(ctx)
	require.NoError(t, err)
	var names []string
	for _, file := range sources.TableFiles {
		names = append(names, file.FileID())
	}
	require.Equal(t, []string{name}, names)
	got, err := reopenedCS.Get(ctx, root)
	require.NoError(t, err)
	require.Equal(t, rootChunk.Data(), got.Data())
}
