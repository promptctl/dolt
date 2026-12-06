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

package dbfactory

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/doltcore/dconfig"
	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/nbs"
	"github.com/dolthub/dolt/go/store/types"
)

func TestFileFactory_CreateDB_SingletonCacheAndBypass(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT

	t.Run("default uses singleton cache", func(t *testing.T) {
		root := t.TempDir()
		nomsDir := filepath.Join(root, "noms")
		require.NoError(t, os.MkdirAll(nomsDir, 0o755))

		urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)

		db1, _, _, err := CreateDB(ctx, nbf, urlStr, map[string]interface{}{ChunkJournalParam: struct{}{}})
		require.NoError(t, err)
		t.Cleanup(func() { _ = CloseAllLocalDatabases() })

		db2, _, _, err := CreateDB(ctx, nbf, urlStr, map[string]interface{}{ChunkJournalParam: struct{}{}})
		require.NoError(t, err)

		require.True(t, db1 == db2, "expected singleton cache to return same DB instance")
	})

	t.Run("closed cache entry is replaced", func(t *testing.T) {
		root := t.TempDir()
		nomsDir := filepath.Join(root, "noms")
		require.NoError(t, os.MkdirAll(nomsDir, 0o755))

		urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
		params := map[string]interface{}{ChunkJournalParam: struct{}{}}

		db1, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = CloseAllLocalDatabases() })
		require.NoError(t, db1.Close())

		db2, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		require.True(t, db1 != db2, "expected a closed store to be replaced")
		_, err = datas.ChunkStoreFromDatabase(db2).Root(ctx)
		require.NoError(t, err)

		db3, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		require.True(t, db2 == db3, "expected the replacement to be cached")
	})

	t.Run("DisableSingletonCacheParam bypasses singleton cache", func(t *testing.T) {
		root := t.TempDir()
		nomsDir := filepath.Join(root, "noms")
		require.NoError(t, os.MkdirAll(nomsDir, 0o755))

		urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
		params := map[string]interface{}{
			ChunkJournalParam:          struct{}{},
			DisableSingletonCacheParam: struct{}{},
		}

		db1, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db1.Close() })

		db2, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db2.Close() })

		require.True(t, db1 != db2, "expected bypass mode to return different DB instances")
	})
}

func TestFileFactory_CreateDB_PanicOnSingletonHit(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT
	params := map[string]interface{}{ChunkJournalParam: struct{}{}}

	nomsURL := func(t *testing.T) string {
		nomsDir := filepath.Join(t.TempDir(), "noms")
		require.NoError(t, os.MkdirAll(nomsDir, 0o755))
		return earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
	}

	t.Run("panics on a hit and names the path", func(t *testing.T) {
		t.Setenv(dconfig.EnvTestPanicOnSingletonHit, "1")
		urlStr := nomsURL(t)

		db, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = CloseAllLocalDatabases() })

		// CreateDB keys the cache by earl.Parse's path, which differs from url.Parse's on Windows.
		urlObj, err := earl.Parse(urlStr)
		require.NoError(t, err)
		require.PanicsWithValue(t, "singleton cache hit opening "+urlObj.Path, func() {
			_, _, _, _ = CreateDB(ctx, nbf, urlStr, params)
		})

		// The panic releases the cache's lock.
		t.Setenv(dconfig.EnvTestPanicOnSingletonHit, "")
		hit, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		require.True(t, db == hit)
	})

	t.Run("replacing a closed entry does not panic", func(t *testing.T) {
		t.Setenv(dconfig.EnvTestPanicOnSingletonHit, "1")
		urlStr := nomsURL(t)

		db, _, _, err := CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
		t.Cleanup(func() { _ = CloseAllLocalDatabases() })
		require.NoError(t, db.Close())

		_, _, _, err = CreateDB(ctx, nbf, urlStr, params)
		require.NoError(t, err)
	})

	t.Run("DisableSingletonCacheParam does not panic", func(t *testing.T) {
		t.Setenv(dconfig.EnvTestPanicOnSingletonHit, "1")
		urlStr := nomsURL(t)
		uncached := map[string]interface{}{
			ChunkJournalParam:          struct{}{},
			DisableSingletonCacheParam: struct{}{},
		}

		db1, _, _, err := CreateDB(ctx, nbf, urlStr, uncached)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db1.Close() })

		db2, _, _, err := CreateDB(ctx, nbf, urlStr, uncached)
		require.NoError(t, err)
		t.Cleanup(func() { _ = db2.Close() })
	})
}

func TestFileFactory_CreateDB_FailOnJournalLockTimeoutParam(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT

	root := t.TempDir()
	nomsDir := filepath.Join(root, "noms")
	require.NoError(t, os.MkdirAll(nomsDir, 0o755))

	urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
	params := map[string]interface{}{
		ChunkJournalParam:             struct{}{},
		DisableSingletonCacheParam:    struct{}{},
		FailOnJournalLockTimeoutParam: struct{}{},
	}

	// First open takes the journal manifest lock and holds it until closed.
	db1, _, _, err := CreateDB(ctx, nbf, urlStr, params)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db1.Close() })

	// Second open should fail fast when the fail-on-timeout flag is honored.
	_, _, _, err = CreateDB(ctx, nbf, urlStr, params)
	require.Error(t, err)
	require.ErrorIs(t, err, nbs.ErrDatabaseLocked)
}

// A journal warning names its store by the directory it is on this
// filesystem, the one the store's URL names, unescaped and in the OS's own
// separators, so an embedder can open the store the warning is about.
func TestFileFactory_CreateDB_JournalWarningNamesTheStoreDirectory(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT
	nomsDir := filepath.Join(t.TempDir(), "a store", "noms")
	require.NoError(t, os.MkdirAll(nomsDir, 0o755))
	urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
	params := map[string]interface{}{
		ChunkJournalParam:          struct{}{},
		DisableSingletonCacheParam: struct{}{},
	}

	// a record length past the journal's maximum: the tail an interrupted
	// write leaves, which the open recovers from and warns about
	tail := bytes.Repeat([]byte{0xFF}, 8)
	require.NoError(t, os.WriteFile(filepath.Join(nomsDir, strings.Repeat("v", 32)), tail, 0o644))

	var observed []nbs.JournalWarning
	ctx = nbs.WithJournalWarningObserver(ctx, func(w nbs.JournalWarning) { observed = append(observed, w) })
	db, _, _, err := CreateDB(ctx, nbf, urlStr, params)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	// The store loads its journal on first use, which is where the recovery warns.
	_, err = datas.ChunkStoreFromDatabase(db).Root(ctx)
	require.NoError(t, err)

	require.NotEmpty(t, observed)
	for _, w := range observed {
		require.Equal(t, nomsDir, w.Store)
	}
}

// TestFileFactory_CreateDbNoCache_ReleasesLockOnFailedOpen checks that an open which fails after taking the journal
// lock releases it.
func TestFileFactory_CreateDbNoCache_ReleasesLockOnFailedOpen(t *testing.T) {
	ctx := context.Background()
	nbf := types.Format_DOLT

	root := t.TempDir()
	nomsDir := filepath.Join(root, "noms")
	require.NoError(t, os.MkdirAll(nomsDir, 0o755))
	// A file where the oldgen directory belongs fails the open after the journaling store is up.
	oldgen := filepath.Join(nomsDir, "oldgen")
	require.NoError(t, os.WriteFile(oldgen, nil, 0o644))

	urlStr := earl.FileUrlFromPath(filepath.ToSlash(nomsDir), os.PathSeparator)
	params := map[string]interface{}{
		ChunkJournalParam:             struct{}{},
		DisableSingletonCacheParam:    struct{}{},
		FailOnJournalLockTimeoutParam: struct{}{},
	}
	_, _, _, err := CreateDB(ctx, nbf, urlStr, params)
	require.Error(t, err)

	require.NoError(t, os.Remove(oldgen))
	db, _, _, err := CreateDB(ctx, nbf, urlStr, params)
	require.NoError(t, err, "the failed open must not hold the journal lock")
	require.NoError(t, db.Close())
}
