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

// A torn-down instance leaves exactly one ref behind: the fetch anchor, at the
// remote head it read. Its own UUID refs are gone.
func TestGitBlobstore_Teardown_LeavesOnlyTheAnchor(t *testing.T) {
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
	require.NoError(t, bs.Teardown(ctx))
	require.NoError(t, bs.Close())

	require.Equal(t, []string{RemoteTrackingRef("origin", DoltDataRef, "last") + "=" + string(head)}, cacheRefs(t, ctx, localRunner))
}

// A cache this fork wrote before it took upstream's anchor still holds the old
// refs/dolt/last-known anchor; tearing an instance down deletes it, leaving
// only the current anchor.
func TestGitBlobstore_Teardown_DeletesTheForksOldAnchor(t *testing.T) {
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
	_, err = localRunner.Run(ctx, git.RunOptions{}, "update-ref", "refs/dolt/last-known/origin/"+trimRefsPrefix(DoltDataRef), string(head))
	require.NoError(t, err)
	require.NoError(t, bs.Teardown(ctx))
	require.NoError(t, bs.Close())

	require.Equal(t, []string{RemoteTrackingRef("origin", DoltDataRef, "last") + "=" + string(head)}, cacheRefs(t, ctx, localRunner))
}

// An instance that never synced has no view of the remote, so tearing it down
// leaves an earlier instance's anchor where it was.
func TestGitBlobstore_Teardown_WithoutSyncKeepsAnEarlierAnchor(t *testing.T) {
	requireGitOnPath(t)
	ctx := context.Background()
	remoteRepo, localRepo, localRunner := newRemoteAndLocalRepos(t, ctx)
	head, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, map[string][]byte{"manifest": []byte("seed\n")}, "seed")
	require.NoError(t, err)

	reader, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin"})
	require.NoError(t, err)
	_, err = reader.Exists(ctx, "manifest")
	require.NoError(t, err)
	require.NoError(t, reader.Teardown(ctx))
	require.NoError(t, reader.Close())

	idle, err := NewGitBlobstoreWithOptions(context.Background(), localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{RemoteName: "origin"})
	require.NoError(t, err)
	require.NoError(t, idle.Teardown(ctx))
	require.NoError(t, idle.Close())

	require.Equal(t, []string{RemoteTrackingRef("origin", DoltDataRef, "last") + "=" + string(head)}, cacheRefs(t, ctx, localRunner))
}
