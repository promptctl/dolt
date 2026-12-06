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

package nbs

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/blobstore"
	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
	"github.com/dolthub/dolt/go/store/types"
)

// An open whose context ends after its fetch wrote the instance's refs, so the build fails, still deletes
// those refs: nothing else knows the instance's id, so a ref left here would pin the fetched snapshot in the
// cache repository for good.
func TestNewGitStore_ACancelledOpenLeavesNoInstanceRefs(t *testing.T) {
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git not found on PATH")
	}
	ctx := context.Background()
	remoteRepo, err := gitrepo.InitBare(ctx, t.TempDir()+"/remote.git")
	require.NoError(t, err)
	_, err = remoteRepo.SetRefToTree(ctx, blobstore.DoltDataRef, nil, "seed empty")
	require.NoError(t, err)
	localRepo, err := gitrepo.InitBare(ctx, t.TempDir()+"/local.git")
	require.NoError(t, err)
	out, err := exec.Command(realGit, "--git-dir", localRepo.GitDir, "remote", "add", "origin", remoteRepo.GitDir).CombinedOutput()
	require.NoError(t, err, string(out))

	// A git whose fetch does its work, says so through |gate|, and then hangs until it is killed: the test
	// ends the open's context at exactly the point where the fetch has written the instance's refs.
	gate := filepath.Join(t.TempDir(), "fetched")
	require.NoError(t, syscall.Mkfifo(gate, 0o600))
	shim := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(shim, "git"), []byte(`#!/bin/sh
for a in "$@"; do
  if [ "$a" = fetch ]; then
    "`+realGit+`" "$@" || exit $?
    echo fetched > "`+gate+`"
    sleep 30 & wait
    exit 0
  fi
done
exec "`+realGit+`" "$@"
`), 0o755))
	t.Setenv("PATH", shim+string(os.PathListSeparator)+os.Getenv("PATH"))

	openCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_, _ = os.ReadFile(gate)
		cancel()
	}()
	_, err = NewGitStore(openCtx, types.Format_DOLT.VersionString(), localRepo.GitDir, blobstore.DoltDataRef, blobstore.GitBlobstoreOptions{RemoteName: "origin"}, 0, NewUnlimitedMemQuotaProvider())
	require.ErrorIs(t, err, context.Canceled)

	refs, err := exec.Command(realGit, "--git-dir", localRepo.GitDir, "for-each-ref", "--format=%(refname)").Output()
	require.NoError(t, err)
	var left []string
	for _, ref := range strings.Fields(string(refs)) {
		if ref != blobstore.RemoteTrackingRef("origin", blobstore.DoltDataRef, "last") {
			left = append(left, ref)
		}
	}
	require.Empty(t, left, "the cancelled open's instance refs")
}
