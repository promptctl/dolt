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

//go:build darwin || linux

package dbfactory

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	filelocks "github.com/dolthub/file-locks"
	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/libraries/utils/earl"
	"github.com/dolthub/dolt/go/store/datas"
	"github.com/dolthub/dolt/go/store/types"
)

// gatedGit puts a git first on PATH whose |subcommand| says it has started through the returned |started|
// FIFO and then waits until the test writes to |proceed|, while |armed| exists; every other git, and
// |subcommand| while |armed| is absent, runs the real git straight through.
func gatedGit(t *testing.T, subcommand string) (started, proceed, armed string) {
	t.Helper()
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	dir := t.TempDir()
	started, proceed, armed = filepath.Join(dir, "started"), filepath.Join(dir, "proceed"), filepath.Join(dir, "armed")
	require.NoError(t, syscall.Mkfifo(started, 0o600))
	require.NoError(t, syscall.Mkfifo(proceed, 0o600))
	shim := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(shim, "git"), []byte(`#!/bin/sh
if [ -e "`+armed+`" ]; then
  for a in "$@"; do
    if [ "$a" = `+subcommand+` ]; then
      rm -f "`+armed+`"
      echo started > "`+started+`"
      cat "`+proceed+`" > /dev/null
      break
    fi
  done
fi
exec "`+realGit+`" "$@"
`), 0o755))
	t.Setenv("PATH", shim+string(os.PathListSeparator)+os.Getenv("PATH"))
	return started, proceed, armed
}

// initLockIsFree reports whether the cache repository |repo|'s init.lock can be taken right now.
func initLockIsFree(t *testing.T, repo string) bool {
	t.Helper()
	lock, err := filelocks.New(filepath.Join(filepath.Dir(repo), "init.lock"))
	require.NoError(t, err)
	defer lock.Close()
	switch err := lock.TryLock(); err {
	case nil:
		require.NoError(t, lock.Unlock())
		return true
	case filelocks.ErrLocked:
		return false
	default:
		require.NoError(t, err)
		return false
	}
}

// The last release tears the store down holding the cache repository's init.lock, so no open builds a new
// store over the repository, and fetches into it, while the teardown's gc prunes it.
func TestGitRemoteTeardownHoldsTheInitLock(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)
	started, proceed, armed := gatedGit(t, "gc")

	db, cs := f.open(t, ctx)
	commitOneChunk(t, ctx, cs)
	require.NoError(t, os.WriteFile(armed, nil, 0o644))
	closed := make(chan error, 1)
	go func() { closed <- db.Close() }()

	_, err := os.ReadFile(started)
	require.NoError(t, err)
	free := initLockIsFree(t, f.repo)
	require.NoError(t, os.WriteFile(proceed, []byte("go\n"), 0o644))
	require.NoError(t, <-closed)
	require.False(t, free, "the teardown's gc ran without the init lock")
	require.Empty(t, instanceRefs(t, f.repo))
}

// An open that waited at the init lock and found the store the open ahead of it built takes its hold and
// leaves the lock before it rebases: the rebase fetches, and other opens of the remote need not wait on it.
func TestGitRemoteOpenRebasesOutsideTheInitLock(t *testing.T) {
	ctx := context.Background()
	f := newGitRemoteFixture(t, ctx)
	// Every read fetches, so the waiting open's rebase does.
	prevTTL := gitBlobstoreSyncForReadTTLOverride
	gitBlobstoreSyncForReadTTLOverride = time.Nanosecond
	t.Cleanup(func() { gitBlobstoreSyncForReadTTLOverride = prevTTL })
	started, proceed, armed := gatedGit(t, "fetch")

	// The test is the open ahead: it takes the init lock, lets the second open miss the cache and wait at
	// the lock, then builds and caches the store itself.
	hashDir := filepath.Dir(f.repo)
	require.NoError(t, os.MkdirAll(hashDir, 0o755))
	initLock, err := filelocks.New(filepath.Join(hashDir, "init.lock"))
	require.NoError(t, err)
	defer initLock.Close()
	require.NoError(t, initLock.Lock())
	missed := make(chan struct{})
	prev := afterGitRemoteCacheMiss
	afterGitRemoteCacheMiss = func() { close(missed) }
	t.Cleanup(func() { afterGitRemoteCacheMiss = prev })

	type opened struct {
		db  datas.Database
		err error
	}
	second := make(chan opened, 1)
	go func() {
		db, _, _, err := CreateDB(ctx, types.Format_DOLT, f.urlStr, f.params)
		second <- opened{db, err}
	}()
	<-missed

	u, err := earl.Parse(f.urlStr)
	require.NoError(t, err)
	remoteURL, ref, err := parseGitRemoteFactoryURL(u, f.params)
	require.NoError(t, err)
	bsOpts, err := gitRemoteHistoryOptions(f.params)
	require.NoError(t, err)
	cs, err := buildGitRemoteStore(ctx, types.Format_DOLT, f.repo, remoteURL, ref, resolveGitRemoteName(f.params), bsOpts)
	require.NoError(t, err)
	first := cacheGitRemote(f.repo, cs)
	require.NoError(t, os.WriteFile(armed, nil, 0o644))
	require.NoError(t, initLock.Unlock())

	_, err = os.ReadFile(started)
	require.NoError(t, err)
	free := initLockIsFree(t, f.repo)
	require.NoError(t, os.WriteFile(proceed, []byte("go\n"), 0o644))
	got := <-second
	require.NoError(t, got.err)
	require.True(t, free, "the waiting open rebased holding the init lock")

	require.NoError(t, got.db.Close())
	require.NoError(t, first.Close())
}
