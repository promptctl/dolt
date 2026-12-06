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

// NOTICE: this file does not exist upstream. It was added to this fork in 2026
// by Brandon Fryslie for the links-issue-tracker (`lit`) project as the
// regression test for patch 7; see the patch ledger README.lit-fork.md at the
// root of this fork points to.

package blobstore

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/blobstore/internal/git"
)

// cacheRefs lists every ref in the local cache repository as "<name> <oid>".
func cacheRefs(t *testing.T, ctx context.Context, runner *git.Runner) []string {
	t.Helper()
	out, err := runner.Run(ctx, git.RunOptions{}, "for-each-ref", "--format=%(refname) %(objectname)")
	require.NoError(t, err)
	return strings.Fields(strings.ReplaceAll(strings.TrimSpace(string(out)), " ", "="))
}

// A closed instance leaves exactly one ref behind: the last-known ref, at the
// remote head it read. Its own UUID refs are gone.
func TestGitBlobstore_Close_LeavesOnlyTheLastKnownRef(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	head, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin"})
	require.NoError(t, err)
	ok, err := bs.Exists(ctx, "manifest")
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, bs.Close())

	require.Equal(t, []string{LastKnownRemoteRef("origin", DoltDataRef) + "=" + string(head)}, cacheRefs(t, ctx, localRunner))
}

// A closed writer publishes what it pushed, not the remote state it fetched
// before pushing: the cache must still hold the objects it just sent.
func TestGitBlobstore_Close_PublishesWhatTheInstancePushed(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	before, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	// The manifest, because only a manifest write pushes; any other key is
	// queued until the next one.
	payload := []byte("written by this instance\n")
	_, err = bs.Put(ctx, "manifest", int64(len(payload)), bytes.NewReader(payload))
	require.NoError(t, err)
	require.NoError(t, bs.Close())

	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	pushed, err := git.NewGitAPIImpl(remoteRunner).ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)
	require.NotEqual(t, before, pushed, "the Put must have moved the remote")
	require.Equal(t, []string{LastKnownRemoteRef("origin", DoltDataRef) + "=" + string(pushed)}, cacheRefs(t, ctx, localRunner))
}

// A read that takes the remote between a push landing and the write's own
// take leaves the cache no head it can vouch for, and Close still publishes
// the commit the instance pushed.
func TestGitBlobstore_Close_PublishesAPushTheCacheCouldNotTakeInOrder(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	bs.syncForReadTTL = 0
	var readErr error
	bs.api = &hookPushGitAPI{GitAPI: bs.api, afterFirstPush: func(context.Context) {
		_, _, readErr = GetBytes(ctx, bs, "manifest", AllRange)
	}}
	payload := []byte("written by this instance\n")
	_, err = bs.Put(ctx, "manifest", int64(len(payload)), bytes.NewReader(payload))
	require.NoError(t, err)
	require.NoError(t, readErr)
	require.NoError(t, bs.Close())

	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	pushed, err := git.NewGitAPIImpl(remoteRunner).ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)
	require.Equal(t, []string{LastKnownRemoteRef("origin", DoltDataRef) + "=" + string(pushed)}, cacheRefs(t, ctx, localRunner))
}

// A read that takes a commit another instance pushed on top of this one's,
// between this one's push and its own take, leaves Close publishing that later
// commit: the newest remote state this instance saw.
func TestGitBlobstore_Close_PublishesALaterCommitAReadTookOverThePush(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	other, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	defer other.Close()
	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin", Identity: testIdentity()})
	require.NoError(t, err)
	bs.syncForReadTTL = 0
	var hookErr error
	bs.api = &hookPushGitAPI{GitAPI: bs.api, afterFirstPush: func(context.Context) {
		later := []byte("pushed on top by another instance\n")
		if _, err := other.Put(ctx, "manifest", int64(len(later)), bytes.NewReader(later)); err != nil {
			hookErr = err
			return
		}
		_, _, hookErr = GetBytes(ctx, bs, "manifest", AllRange)
	}}
	payload := []byte("written by this instance\n")
	_, err = bs.Put(ctx, "manifest", int64(len(payload)), bytes.NewReader(payload))
	require.NoError(t, err)
	require.NoError(t, hookErr)
	require.NoError(t, bs.Close())

	remoteRunner, err := git.NewRunner(remoteRepo.GitDir)
	require.NoError(t, err)
	later, err := git.NewGitAPIImpl(remoteRunner).ResolveRefCommit(ctx, DoltDataRef)
	require.NoError(t, err)
	published, err := git.NewGitAPIImpl(localRunner).ResolveRefCommit(ctx, LastKnownRemoteRef("origin", DoltDataRef))
	require.NoError(t, err)
	require.Equal(t, later, published)
}

// An instance that never synced has no view of the remote, so closing it
// leaves an earlier instance's published state where it was.
func TestGitBlobstore_Close_WithoutSyncKeepsAnEarlierLastKnownRef(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	head, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	reader, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin"})
	require.NoError(t, err)
	_, err = reader.Exists(ctx, "manifest")
	require.NoError(t, err)
	require.NoError(t, reader.Close())

	idle, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin"})
	require.NoError(t, err)
	require.NoError(t, idle.Close())

	require.Equal(t, []string{LastKnownRemoteRef("origin", DoltDataRef) + "=" + string(head)}, cacheRefs(t, ctx, localRunner))
}
