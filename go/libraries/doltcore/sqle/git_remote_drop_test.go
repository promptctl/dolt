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
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dtestutils"
	"github.com/dolthub/dolt/go/libraries/doltcore/env"
	"github.com/dolthub/dolt/go/libraries/doltcore/sqle/dsess"
	"github.com/dolthub/dolt/go/libraries/doltcore/table/editor"
	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
	"github.com/dolthub/dolt/go/store/types"
)

// A git remote whose cache repository lives under a database moves with the database when it is dropped:
// the drop lets go of the remote, so tearing the engine down afterwards has nothing left to fail on, and a
// database re-created under the same name opens the remote afresh and pushes to it.
func TestDropDatabaseReleasesTheGitRemotesUnderIt(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}
	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, filepath.Join(t.TempDir(), "remote.git"))
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, "refs/heads/main", map[string][]byte{"README": []byte("seed\n")}, "seed")
	require.NoError(t, err)
	remote := env.NewRemote("origin", "git+file://"+filepath.ToSlash(remoteRepo.GitDir), nil)

	dEnv := dtestutils.CreateTestEnvForLocalFilesystem()
	db, err := NewDatabase(ctx, "dolt", dEnv.DbData(ctx), editor.Options{})
	require.NoError(t, err)
	engine, sqlCtx, err := NewTestEngine(dEnv, ctx, db)
	require.NoError(t, err)
	pro := dsess.DSessFromSess(sqlCtx.Session).Provider().(*DoltDatabaseProvider)

	push := func(data string) {
		t.Helper()
		sqlCtx.SetCurrentDatabase("mytest")
		ddb, err := pro.GetRemoteDB(sqlCtx, types.Format_DOLT, remote)
		require.NoError(t, err)
		commitChunk(t, ctx, ddb, data)
		require.NoError(t, ddb.Close())
	}

	require.NoError(t, ExecuteSqlOnEngine(sqlCtx, engine, "CREATE DATABASE mytest;"))
	push("before the drop\n")
	sqlCtx.SetCurrentDatabase("dolt")
	require.NoError(t, ExecuteSqlOnEngine(sqlCtx, engine, "DROP DATABASE mytest;"))

	require.NoError(t, ExecuteSqlOnEngine(sqlCtx, engine, "CREATE DATABASE mytest;"))
	push("after the drop\n")
	require.NoError(t, pro.Teardown(ctx), "the re-created database's hold tears down cleanly")
	sqlCtx.SetCurrentDatabase("dolt")
	require.NoError(t, ExecuteSqlOnEngine(sqlCtx, engine, "DROP DATABASE mytest;"))
	require.NoError(t, pro.Teardown(ctx), "nothing the drop moved is left to tear down")
}
