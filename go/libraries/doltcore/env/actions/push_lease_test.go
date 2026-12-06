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
// links-issue-tracker (`lit`) project as a regression test for patch 9. What it
// covers, why, and what would let it be dropped are recorded in the patch ledger
// that README.lit-fork.md at the root of this fork points to.

package actions

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/ref"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

// headRecordingHook records the head of every dataset a commit hook runs for.
type headRecordingHook struct {
	mu    sync.Mutex
	heads map[string][]hash.Hash
}

func (h *headRecordingHook) Execute(_ context.Context, ds datas.Dataset, _ *doltdb.DoltDB) (func(context.Context) error, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	addr, _ := ds.MaybeHeadAddr()
	h.heads[ds.ID()] = append(h.heads[ds.ID()], addr)
	return nil, nil
}
func (h *headRecordingHook) ExecuteForWorkingSets() bool  { return false }
func (h *headRecordingHook) ExecuteForReplicaWrite() bool { return false }

func (h *headRecordingHook) ran(dsID string) []hash.Hash {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]hash.Hash(nil), h.heads[dsID]...)
}

// leaseFixture is a source database holding  c0 <- c1 <- c2  and  c0 <- x,
// and a destination whose main is |at|, with a hook recording its commits.
type leaseFixture struct {
	src, dest  *doltdb.DoltDB
	c1, c2, x  *doltdb.Commit
	hook       *headRecordingHook
	destRef    ref.BranchRef
	remoteRef  ref.RemoteRef
	tempTables string
}

func newLeaseFixture(t *testing.T) *leaseFixture {
	ctx := context.Background()
	load := func() *doltdb.DoltDB {
		ddb, err := doltdb.LoadDoltDB(ctx, types.Format_DOLT, doltdb.InMemDoltDB, filesys.LocalFS)
		require.NoError(t, err)
		t.Cleanup(func() { _ = ddb.Close() })
		return ddb
	}
	src := load()
	require.NoError(t, src.WriteEmptyRepo(ctx, "main", "test", "test@test.com"))
	c0, err := src.ResolveCommitRef(ctx, ref.NewBranchRef("main"))
	require.NoError(t, err)
	root, err := c0.GetRootValue(ctx)
	require.NoError(t, err)
	_, rootHash, err := src.WriteRootValue(ctx, root)
	require.NoError(t, err)
	child := func(parent *doltdb.Commit, desc string) *doltdb.Commit {
		meta, err := datas.NewCommitMeta("test", "test@test.com", desc)
		require.NoError(t, err)
		c, err := src.CommitDanglingWithParentCommits(ctx, rootHash, []*doltdb.Commit{parent}, meta)
		require.NoError(t, err)
		return c
	}
	c1 := child(c0, "c1")
	f := &leaseFixture{
		src:        src,
		dest:       load(),
		c1:         c1,
		c2:         child(c1, "c2"),
		x:          child(c0, "x"),
		hook:       &headRecordingHook{heads: map[string][]hash.Hash{}},
		destRef:    ref.NewBranchRef("main"),
		remoteRef:  ref.NewRemoteRef("origin", "main"),
		tempTables: t.TempDir(),
	}
	_, err = Push(ctx, f.tempTables, ref.FastForwardOnly, f.destRef, f.remoteRef, f.src, f.dest, c1, nil)
	require.NoError(t, err)
	f.dest.PrependCommitHooks(ctx, f.hook)
	return f
}

func leased(c *doltdb.Commit) ref.UpdateMode {
	h, err := c.HashOf()
	if err != nil {
		panic(err)
	}
	return ref.UpdateMode{Force: true, Lease: &h}
}

func mustHash(t *testing.T, c *doltdb.Commit) hash.Hash {
	h, err := c.HashOf()
	require.NoError(t, err)
	return h
}

// A leased push moves the branch through the same head update a forced push
// does, so the destination's commit hooks (replication, push-on-write) run for
// it; a fast-forward is reported as an update, not a forced one.
func TestLeasedFastForwardPushRunsCommitHooks(t *testing.T) {
	ctx := context.Background()
	f := newLeaseFixture(t)

	res, err := Push(ctx, f.tempTables, leased(f.c1), f.destRef, f.remoteRef, f.src, f.dest, f.c2, nil)
	require.NoError(t, err)
	require.Equal(t, PushResultTypeUpdated, res.Type)
	require.Equal(t, []hash.Hash{mustHash(t, f.c2)}, f.hook.ran(f.destRef.String()))
}

// A leased push that rewrites history is reported as a forced update.
func TestLeasedRewritePushIsReportedForced(t *testing.T) {
	ctx := context.Background()
	f := newLeaseFixture(t)

	res, err := Push(ctx, f.tempTables, leased(f.c1), f.destRef, f.remoteRef, f.src, f.dest, f.x, nil)
	require.NoError(t, err)
	require.Equal(t, PushResultTypeForced, res.Type)
	require.Equal(t, []hash.Hash{mustHash(t, f.x)}, f.hook.ran(f.destRef.String()))
}

// A stale lease is refused with ErrStaleInfo: the branch stays where it was
// and no commit hook runs.
func TestStaleLeasePushRunsNoCommitHooks(t *testing.T) {
	ctx := context.Background()
	f := newLeaseFixture(t)

	_, err := Push(ctx, f.tempTables, leased(f.x), f.destRef, f.remoteRef, f.src, f.dest, f.c2, nil)
	require.ErrorIs(t, err, datas.ErrStaleInfo)
	head, err := f.dest.ResolveCommitRef(ctx, f.destRef)
	require.NoError(t, err)
	require.Equal(t, mustHash(t, f.c1), mustHash(t, head))
	require.Empty(t, f.hook.ran(f.destRef.String()))
}

// A forced or leased push into a destination that ignores working sets, as a
// git or file remote does, moves the branch and adds no working set for it.
func TestForcedPushAddsNoWorkingSetToADestinationThatIgnoresThem(t *testing.T) {
	ctx := context.Background()
	for name, mode := range map[string]func(f *leaseFixture) ref.UpdateMode{
		"forced": func(*leaseFixture) ref.UpdateMode { return ref.UpdateMode{Force: true} },
		"leased": func(f *leaseFixture) ref.UpdateMode { return leased(f.c1) },
	} {
		t.Run(name, func(t *testing.T) {
			f := newLeaseFixture(t)
			_, err := Push(ctx, f.tempTables, mode(f), f.destRef, f.remoteRef, f.src, f.dest, f.x, nil)
			require.NoError(t, err)
			head, err := f.dest.ResolveCommitRef(ctx, f.destRef)
			require.NoError(t, err)
			require.Equal(t, mustHash(t, f.x), mustHash(t, head))
			wsRef, err := ref.WorkingSetRefForHead(f.destRef)
			require.NoError(t, err)
			_, err = f.dest.ResolveWorkingSet(ctx, wsRef)
			require.ErrorIs(t, err, doltdb.ErrWorkingSetNotFound)
		})
	}
}
