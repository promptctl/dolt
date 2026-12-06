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

// NOTICE: this file does not exist upstream. It was added to this fork in 2026
// by Brandon Fryslie for the links-issue-tracker (`lit`) project as a
// regression test for patch 21; see README.lit-fork.md at the root of this fork.

package blobstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	git "github.com/dolthub/dolt/go/store/blobstore/internal/git"
)

func TestCommitTree(t *testing.T) {
	file := func(path, oid string) git.TreeEntry {
		return git.TreeEntry{Mode: "100644", Type: git.ObjectTypeBlob, OID: git.OID(oid), Name: path}
	}
	dir := func(path string) git.TreeEntry {
		return git.TreeEntry{Mode: "040000", Type: git.ObjectTypeTree, OID: "tree", Name: path}
	}
	write := func(key string, chunked bool, files ...git.TreeEntry) pendingWrite {
		if chunked {
			return pendingWrite{key: key, plan: putPlan{key: dir(key), parts: files}}
		}
		return pendingWrite{key: key, plan: putPlan{key: files[0]}}
	}
	names := func(entries []git.TreeEntry) []string {
		var out []string
		for _, e := range entries {
			out = append(out, e.Name+"@"+e.OID.String())
		}
		return out
	}

	for _, tc := range []struct {
		name         string
		parent       []git.TreeEntry
		keep         keepPath
		writes       []pendingWrite
		wantTree     []string
		wantPruned   []string
		wantReplaced []string
	}{
		{
			name:         "a blob written over a blob",
			parent:       []git.TreeEntry{file("a", "old"), file("manifest", "m")},
			keep:         keepEveryPath,
			writes:       []pendingWrite{write("a", false, file("a", "new"))},
			wantTree:     []string{"a@new", "manifest@m"},
			wantReplaced: []string{"a"},
		},
		{
			name:         "a chunked write over a blob",
			parent:       []git.TreeEntry{file("a", "old")},
			keep:         keepEveryPath,
			writes:       []pendingWrite{write("a", true, file("a/0001", "p1"), file("a/0002", "p2"))},
			wantTree:     []string{"a/0001@p1", "a/0002@p2"},
			wantReplaced: []string{"a"},
		},
		{
			name:         "a shorter chunked write over a chunked object leaves none of its old parts",
			parent:       []git.TreeEntry{dir("a"), file("a/0001", "o1"), file("a/0002", "o2"), file("a/0003", "o3")},
			keep:         keepEveryPath,
			writes:       []pendingWrite{write("a", true, file("a/0001", "n1"), file("a/0002", "n2"))},
			wantTree:     []string{"a/0001@n1", "a/0002@n2"},
			wantReplaced: []string{"a", "a/0001", "a/0002", "a/0003"},
		},
		{
			name:         "a blob over a chunked object",
			parent:       []git.TreeEntry{dir("a"), file("a/0001", "o1")},
			keep:         keepEveryPath,
			writes:       []pendingWrite{write("a", false, file("a", "new"))},
			wantTree:     []string{"a@new"},
			wantReplaced: []string{"a", "a/0001"},
		},
		{
			name:     "a key replaces only itself and what lies under it, not a key it prefixes",
			parent:   []git.TreeEntry{file("ab", "ab"), dir("ab2"), file("ab2/0001", "x")},
			keep:     keepEveryPath,
			writes:   []pendingWrite{write("a", false, file("a", "a"))},
			wantTree: []string{"a@a", "ab@ab", "ab2/0001@x"},
		},
		{
			name:         "the manifest's table set prunes every other path",
			parent:       []git.TreeEntry{file("manifest", "m"), file("t1", "t1"), file("old", "old"), dir("old2"), file("old2/0001", "o")},
			keep:         keepManifestTables([]byte("5:__DOLT__:lock:root:gcgen:t1:1")),
			writes:       []pendingWrite{write("manifest", false, file("manifest", "m2"))},
			wantTree:     []string{"manifest@m2", "t1@t1"},
			wantPruned:   []string{"old", "old2", "old2/0001"},
			wantReplaced: []string{"manifest"},
		},
		{
			name:     "an unreadable manifest prunes nothing",
			parent:   []git.TreeEntry{file("manifest", "m"), file("old", "old")},
			keep:     keepManifestTables([]byte("not a manifest")),
			writes:   []pendingWrite{write("t2", false, file("t2", "t2"))},
			wantTree: []string{"manifest@m", "old@old", "t2@t2"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tree, pruned, replaced := commitTree(tc.parent, tc.keep, tc.writes)
			require.Equal(t, tc.wantTree, names(tree))
			require.Equal(t, tc.wantPruned, pruned)
			require.Equal(t, tc.wantReplaced, replaced)
		})
	}
}

// A write whose key lies beneath a file the remote holds fails at its Put,
// and the next manifest commit is not held up by it.
func TestGitBlobstore_AWriteBeneathAFileFailsAtItsPut(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m\n"), "x": []byte("file")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer bs.Close()

	_, manifestVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	_, err = PutBytes(ctx, bs, "x/y", []byte("under a file"))
	require.ErrorContains(t, err, `"x/y" lies beneath the file "x"`)
	_, err = bs.CheckAndPut(ctx, manifestVer, "manifest", 3, bytes.NewReader([]byte("m2\n")))
	require.NoError(t, err)
}

// Once a deferred chunked write is pushed, its version is the tree the remote
// holds at its key, not the placeholder it was cached under.
func TestGitBlobstore_APushedChunkedWriteHasTheRemotesVersion(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m\n")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity(), MaxPartSize: 4})
	require.NoError(t, err)
	defer bs.Close()

	_, manifestVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	want := []byte("0123456789")
	_, err = PutBytes(ctx, bs, "big", want)
	require.NoError(t, err)
	_, err = bs.CheckAndPut(ctx, manifestVer, "manifest", 3, bytes.NewReader([]byte("m2\n")))
	require.NoError(t, err)

	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	remoteAPI := git.NewGitAPIImpl(remoteRunner)
	head, err := remoteAPI.ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)

	got, ver, err := GetBytes(ctx, bs, "big", AllRange)
	require.NoError(t, err)
	require.Equal(t, want, got)
	require.Equal(t, entryAt(t, ctx, remoteAPI, head, "big").OID.String(), ver)
}

// doneSignalingCtx closes |waiting| the first time anyone asks for its Done
// channel, which a reader does exactly when it starts waiting on another's
// materialization.
type doneSignalingCtx struct {
	context.Context
	once    sync.Once
	waiting chan struct{}
}

func (c *doneSignalingCtx) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

type readerFunc func(p []byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) { return f(p) }

// A reader waiting on a blob another reader started materializing still gets
// the blob when the starter's context ends mid-copy.
func TestGitBlobstore_AMaterializationItsStartersContextEndedIsFinishedByAWaiter(t *testing.T) {
	want := []byte("the blob's bytes")
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	started := make(chan struct{})
	ctxB := &doneSignalingCtx{Context: context.Background(), waiting: make(chan struct{})}

	var calls atomic.Int32
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			if calls.Add(1) > 1 {
				return io.NopCloser(bytes.NewReader(want)), nil
			}
			close(started)
			// The starter's copy runs until the other reader is waiting on
			// it, then the starter's context ends.
			return io.NopCloser(readerFunc(func([]byte) (int, error) {
				<-ctxB.waiting
				cancelA()
				return 0, ctxA.Err()
			})), nil
		},
	})

	startErr := make(chan error, 1)
	go func() {
		_, err := gbs.openMaterialized(ctxA, "oid")
		startErr <- err
	}()
	<-started

	require.Equal(t, want, readMaterialized(t, gbs, ctxB, "oid"))
	require.ErrorIs(t, <-startErr, context.Canceled)
	require.Equal(t, int32(2), calls.Load())
}

// A reader waiting on a blob another reader started materializing gets the
// starter's error when the starter's git fails, without running git again.
func TestGitBlobstore_AReaderWaitingOnAFailedMaterializationSharesItsError(t *testing.T) {
	gitFailed := errors.New("git cat-file: exit status 128")
	started := make(chan struct{})
	waiter := &doneSignalingCtx{Context: context.Background(), waiting: make(chan struct{})}

	var calls atomic.Int32
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			if calls.Add(1) == 1 {
				close(started)
			}
			// The starter's git fails once the other reader is waiting on it.
			return closeErrReadCloser{Reader: readerFunc(func([]byte) (int, error) {
				<-waiter.waiting
				return 0, io.EOF
			}), err: gitFailed}, nil
		},
	})

	startErr := make(chan error, 1)
	go func() {
		_, err := gbs.openMaterialized(context.Background(), "oid")
		startErr <- err
	}()
	<-started

	_, err := gbs.openMaterialized(waiter, "oid")
	require.ErrorIs(t, err, gitFailed)
	require.ErrorIs(t, <-startErr, gitFailed)
	require.Equal(t, int32(1), calls.Load())
}

// materializingBlobstore is a GitBlobstore over |api| holding only what
// materializing a blob needs.
func materializingBlobstore(t *testing.T, api git.GitAPI) *GitBlobstore {
	closing, stopCopies := context.WithCancel(context.Background())
	gbs := &GitBlobstore{api: api, materializedBlobs: map[git.OID]*materializedBlob{}, closing: closing, stopCopies: stopCopies}
	t.Cleanup(func() { require.NoError(t, gbs.removeMaterializeDir()) })
	return gbs
}

// readMaterialized reads the whole of |oid|'s materialized copy.
func readMaterialized(t *testing.T, gbs *GitBlobstore, ctx context.Context, oid git.OID) []byte {
	t.Helper()
	f, err := gbs.openMaterialized(ctx, oid)
	require.NoError(t, err)
	defer f.Close()
	got, err := io.ReadAll(f)
	require.NoError(t, err)
	return got
}

// Close stops the copies in flight, which run on contexts no reader will
// end, waits for them and for the readers waiting on them, and refuses those
// readers: each copy has ended when Close returns, and the directory is gone.
func TestGitBlobstore_CloseStopsTheCopiesInFlightAndWaitsForThem(t *testing.T) {
	copying, copyEnded := make(chan struct{}), make(chan struct{})
	waiter := &doneSignalingCtx{Context: context.Background(), waiting: make(chan struct{})}
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			close(copying)
			// As `git cat-file` does, the copy runs until its context ends.
			return io.NopCloser(readerFunc(func([]byte) (int, error) {
				<-ctx.Done()
				close(copyEnded)
				return 0, ctx.Err()
			})), nil
		},
	})
	read := func(ctx context.Context, errs chan<- error) {
		_, err := gbs.openMaterialized(ctx, "oid")
		errs <- err
	}
	startErr, waitErr := make(chan error, 1), make(chan error, 1)
	go read(context.Background(), startErr)
	<-copying
	go read(waiter, waitErr)
	<-waiter.waiting

	require.NoError(t, gbs.removeMaterializeDir())
	select {
	case <-copyEnded:
	default:
		t.Fatal("Close returned with a copy in flight")
	}
	require.NoDirExists(t, gbs.materializeDir)
	require.ErrorContains(t, <-startErr, "after Close")
	require.ErrorContains(t, <-waitErr, "after Close")
}

// Opening a blobstore makes nothing on disk: an open that fails after it, and
// never reaches Close, leaves nothing behind.
func TestGitBlobstore_OpeningMakesNoTempDirectory(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	_, err := NewGitBlobstoreWithOptions(context.Background(), filepath.Join(tmp, "repo.git"), DoltDataRef, GitBlobstoreOptions{})
	require.NoError(t, err)
	entries, err := os.ReadDir(tmp)
	require.NoError(t, err)
	require.Empty(t, entries)
}

// gatedListGitAPI holds the first listing until |release| closes, having
// closed |listing|.
type gatedListGitAPI struct {
	git.GitAPI
	listing, release chan struct{}
	gated            atomic.Bool
}

func (g *gatedListGitAPI) ListTreeRecursive(ctx context.Context, commit git.OID) ([]git.TreeEntry, error) {
	if !g.gated.Swap(true) {
		close(g.listing)
		<-g.release
	}
	return g.GitAPI.ListTreeRecursive(ctx, commit)
}

// A read that fetched the remote before a write's push, and whose listing
// lands after the write took its commit, does not undo the commit: the read
// looks again and both end on the pushed head.
func TestGitBlobstore_AnOlderHeadLandingAfterAWriteDoesNotUndoIt(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	seed, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m1\n")}, "seed")
	require.NoError(t, err)
	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	remoteAPI := git.NewGitAPIImpl(remoteRunner)
	seedVer := entryAt(t, ctx, remoteAPI, git.OID(seed), "manifest").OID.String()

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer bs.Close()
	bs.syncForReadTTL = 0
	api := &gatedListGitAPI{GitAPI: bs.api, listing: make(chan struct{}), release: make(chan struct{})}
	bs.api = api

	// The read fetches the seed head and is held listing it.
	type read struct {
		data []byte
		err  error
	}
	readDone := make(chan read, 1)
	go func() {
		data, _, err := GetBytes(ctx, bs, "manifest", AllRange)
		readDone <- read{data, err}
	}()
	<-api.listing

	// The write runs to completion while the read is held.
	ver, err := bs.CheckAndPut(ctx, seedVer, "manifest", 3, bytes.NewReader([]byte("m2\n")))
	require.NoError(t, err)
	close(api.release)
	r := <-readDone
	require.NoError(t, r.err)
	require.Equal(t, "m2\n", string(r.data), "the read returned the head the write replaced")

	head, err := remoteAPI.ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)
	got, gotVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	require.Equal(t, "m2\n", string(got))
	require.Equal(t, ver, gotVer)
	bs.cacheMu.RLock()
	require.Equal(t, head, bs.cacheHead)
	bs.cacheMu.RUnlock()
}

// A read that syncs while a write's push is held completes without waiting
// for it, and the write's commit, which that read's take keeps the cache from
// placing in order, is what the next read finds.
func TestGitBlobstore_AReadDuringAPushNeitherWaitsNorHidesTheCommit(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m1\n")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer bs.Close()
	bs.syncForReadTTL = 0
	var midRead []byte
	var midErr error
	bs.api = &hookPushGitAPI{GitAPI: bs.api, onFirstPush: func(context.Context) {
		midRead, _, midErr = GetBytes(ctx, bs, "manifest", AllRange)
	}}

	_, manifestVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	_, err = PutBytes(ctx, bs, "t1", []byte("table"))
	require.NoError(t, err)
	ver, err := bs.CheckAndPut(ctx, manifestVer, "manifest", 3, bytes.NewReader([]byte("m2\n")))
	require.NoError(t, err)
	require.NoError(t, midErr)
	require.Equal(t, "m1\n", string(midRead))

	got, gotVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	require.Equal(t, "m2\n", string(got))
	require.Equal(t, ver, gotVer)
	got, _, err = GetBytes(ctx, bs, "t1", AllRange)
	require.NoError(t, err)
	require.Equal(t, "table", string(got))
}

// closeErrReadCloser reads |Reader| and fails on Close, as a git stream whose
// process exited nonzero does.
type closeErrReadCloser struct {
	io.Reader
	err error
}

func (c closeErrReadCloser) Close() error { return c.err }

// A blob whose git failed is not materialized as the empty file it read as;
// the next read of it materializes the blob.
func TestGitBlobstore_ABlobWhoseGitFailedIsNotMaterialized(t *testing.T) {
	ctx := context.Background()
	want := []byte("the blob's bytes")
	gitFailed := errors.New("git cat-file: exit status 128")
	var calls atomic.Int32
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			if calls.Add(1) == 1 {
				return closeErrReadCloser{Reader: bytes.NewReader(nil), err: gitFailed}, nil
			}
			return io.NopCloser(bytes.NewReader(want)), nil
		},
	})

	_, err := gbs.openMaterialized(ctx, "oid")
	require.ErrorIs(t, err, gitFailed)
	require.Equal(t, want, readMaterialized(t, gbs, ctx, "oid"))
}

// A ranged read after Close fails, rather than leaving behind a materialized
// copy nothing will remove.
func TestGitBlobstore_MaterializingAfterCloseFails(t *testing.T) {
	var calls atomic.Int32
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			calls.Add(1)
			return io.NopCloser(bytes.NewReader([]byte("bytes"))), nil
		},
	})
	require.NoError(t, gbs.removeMaterializeDir())

	_, err := gbs.openMaterialized(context.Background(), "oid")
	require.ErrorContains(t, err, "after Close")
	require.Zero(t, calls.Load(), "no git starts for a copy refused after Close")
}

// A CheckAndPut that loses its race to another instance's write leaves the
// cache where its error says the remote is: the next read, within the sync
// window, returns the manifest at the version the error reported.
func TestGitBlobstore_ALostCheckAndPutLeavesTheCacheAtTheVersionItReported(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m1\n")}, "seed")
	require.NoError(t, err)
	open := func() *GitBlobstore {
		bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, bs.Close()) })
		return bs
	}
	a, b := open(), open()

	_, seedVer, err := GetBytes(ctx, a, "manifest", AllRange)
	require.NoError(t, err)
	_, err = b.CheckAndPut(ctx, seedVer, "manifest", 3, bytes.NewReader([]byte("m2\n")))
	require.NoError(t, err)

	_, err = a.CheckAndPut(ctx, seedVer, "manifest", 3, bytes.NewReader([]byte("m3\n")))
	var lost CheckAndPutError
	require.ErrorAs(t, err, &lost)
	got, ver, err := GetBytes(ctx, a, "manifest", AllRange)
	require.NoError(t, err)
	require.Equal(t, "m2\n", string(got))
	require.Equal(t, lost.ActualVersion, ver)
}

// hookFetchGitAPI runs |fetch| in place of each FetchRef, numbered from 1.
type hookFetchGitAPI struct {
	git.GitAPI
	calls atomic.Int32
	fetch func(n int32, ctx context.Context, remote, srcRef, dstRef string) error
}

func (h *hookFetchGitAPI) FetchRef(ctx context.Context, remote, srcRef, dstRef string) error {
	return h.fetch(h.calls.Add(1), ctx, remote, srcRef, dstRef)
}

// A read that starts after the remote moved takes the head it moved to, even
// when a slower fetch, begun before the move, finishes writing the tracking ref
// after this read's fetch did: the read never takes the older head.
func TestGitBlobstore_AReadNeverTakesAnOlderHeadASlowerFetchWrote(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("old\n")}, "old")
	require.NoError(t, err)
	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	remoteAPI := git.NewGitAPIImpl(remoteRunner)
	oldHead, err := remoteAPI.ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer bs.Close()
	bs.syncForReadTTL = 0

	slowStarted, slowWrote, laterFetched := make(chan struct{}), make(chan struct{}), make(chan struct{})
	later := &doneSignalingCtx{Context: context.Background(), waiting: make(chan struct{})}
	realAPI := bs.api
	bs.api = &hookFetchGitAPI{GitAPI: realAPI, fetch: func(n int32, ctx context.Context, remote, srcRef, dstRef string) error {
		// Nothing here asks for the later read's Done channel: only its wait
		// for a fetch in flight does.
		ctx = context.WithoutCancel(ctx)
		switch n {
		case 1:
			// The slow fetch reads the remote at the old head, and writes the
			// tracking ref only once the later read is fetching, or waits to.
			if err := realAPI.FetchRef(ctx, remote, srcRef, dstRef); err != nil {
				return err
			}
			close(slowStarted)
			select {
			case <-later.waiting:
			case <-laterFetched:
			}
			defer close(slowWrote)
			return realAPI.UpdateRef(ctx, dstRef, oldHead, "a fetch that read the remote before it moved")
		case 2:
			err := realAPI.FetchRef(ctx, remote, srcRef, dstRef)
			close(laterFetched)
			<-slowWrote
			return err
		default:
			return realAPI.FetchRef(ctx, remote, srcRef, dstRef)
		}
	}}

	slowErr := make(chan error, 1)
	go func() { slowErr <- bs.syncForRead(context.Background()) }()
	<-slowStarted
	_, err = remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("new\n")}, "new")
	require.NoError(t, err)

	require.NoError(t, bs.syncForRead(later))
	require.NoError(t, <-slowErr)
	got, _, err := readAll(bs.getFromCache(ctx, gitblobstoreManifestKey, AllRange))
	require.NoError(t, err)
	require.Equal(t, "new\n", string(got), "the manifest the read that began after the move left cached")
}

func readAll(rc io.ReadCloser, _ uint64, ver string, err error) ([]byte, string, error) {
	if err != nil {
		return nil, "", err
	}
	defer rc.Close()
	b, err := io.ReadAll(rc)
	return b, ver, err
}

// A write does not wait on a read's fetch: with a read's fetch hung on the
// network, a write on the same instance still fetches, commits and pushes.
func TestGitBlobstore_AWriteDoesNotWaitOnAReadsFetch(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("m1\n")}, "seed")
	require.NoError(t, err)
	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer bs.Close()
	bs.syncForReadTTL = 0

	hung, release := make(chan struct{}), make(chan struct{})
	realAPI := bs.api
	bs.api = &hookFetchGitAPI{GitAPI: realAPI, fetch: func(n int32, ctx context.Context, remote, srcRef, dstRef string) error {
		if n == 1 {
			close(hung)
			<-release
		}
		return realAPI.FetchRef(ctx, remote, srcRef, dstRef)
	}}
	readErr := make(chan error, 1)
	go func() { readErr <- bs.syncForRead(context.Background()) }()
	<-hung

	_, err = bs.Put(ctx, "dir/key", 5, strings.NewReader("value"))
	require.NoError(t, err, "a write while a read's fetch hangs")
	close(release)
	require.NoError(t, <-readErr)
}

// A reader whose copy is made gets it, even when its context ends the moment
// the copy is done.
func TestGitBlobstore_AMadeCopyWinsOverAnEndedContext(t *testing.T) {
	want := []byte("the blob's bytes")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gbs := materializingBlobstore(t, fakeGitAPI{
		blobReader: func(context.Context, git.OID) (io.ReadCloser, error) {
			r := bytes.NewReader(want)
			return io.NopCloser(readerFunc(func(p []byte) (int, error) {
				n, err := r.Read(p)
				if err == io.EOF {
					cancel()
				}
				return n, err
			})), nil
		},
	})
	require.Equal(t, want, readMaterialized(t, gbs, ctx, "oid"))
}
