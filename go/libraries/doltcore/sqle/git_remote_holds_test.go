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

package sqle

import (
	"context"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dolthub/go-mysql-server/sql"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dbfactory"
	"github.com/dolthub/dolt/go/libraries/doltcore/doltdb"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/libraries/utils/filesys"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
	"github.com/dolthub/dolt/go/store/types"
)

// Two engines in one process hold the same git remote: tearing one down leaves the remote's store open
// for the other, whose push still lands, and tearing the last one down deletes the store's refs.
func TestProviderTeardownReleasesOnlyItsOwnGitRemoteHolds(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}
	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(t.TempDir(), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)
	remote := env.NewRemote("origin", "git+file://"+filepath.ToSlash(remoteRepo.GitDir), nil)

	cacheBase := t.TempDir()
	newProvider := func() (*DoltDatabaseProvider, dbfactory.GRPCDialProvider) {
		p, err := NewDoltDatabaseProvider("main", filesys.LocalFS, sql.EngineOverrides{})
		require.NoError(t, err)
		p.SetGitCacheBaseFor(func(string) string { return cacheBase })
		return p, p.gitRemoteDialer(nil, t.TempDir())
	}
	push := func(p *DoltDatabaseProvider, dialer dbfactory.GRPCDialProvider, data string) {
		t.Helper()
		ddb, err := p.getRemoteDB(ctx, types.Format_DOLT, remote, dialer)
		require.NoError(t, err)
		commitChunk(t, ctx, ddb, data)
		require.NoError(t, ddb.Close())
	}

	e1, dialer1 := newProvider()
	e2, dialer2 := newProvider()
	push(e1, dialer1, "from engine 1\n")
	push(e2, dialer2, "from engine 2\n")

	params, err := remote.DBFactoryParams(dialer1)
	require.NoError(t, err)
	u, err := earl.Parse(remote.Url)
	require.NoError(t, err)
	repo, err := dbfactory.GitRemoteCacheKey(u, params)
	require.NoError(t, err)
	held := storeRefs(t, repo)
	require.Len(t, held, 1, "both engines hold the one store for the remote")

	require.NoError(t, e1.Teardown(ctx))
	require.Equal(t, held, storeRefs(t, repo), "a store engine 2 still holds keeps its refs")
	push(e2, dialer2, "after engine 1 closed\n")

	require.NoError(t, e2.Teardown(ctx))
	require.Empty(t, storeRefs(t, repo), "the last engine's teardown deletes the store's refs")
}

func commitChunk(t *testing.T, ctx context.Context, ddb *doltdb.DoltDB, data string) {
	t.Helper()
	cs := ddb.ValueReadWriter().(*types.ValueStore).ChunkStore()
	c := chunks.NewChunk([]byte(data))
	require.NoError(t, cs.Put(ctx, c, func(chunks.Chunk) chunks.InsertAddrsCb {
		return func(context.Context, hash.HashSet, chunks.PendingRefExists) error { return nil }
	}))
	last, err := cs.Root(ctx)
	require.NoError(t, err)
	ok, err := cs.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok)
}

// storeRefs returns, by store instance id, the refs each instance owns in the cache repository |gitDir|.
func storeRefs(t *testing.T, gitDir string) map[string][]string {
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
