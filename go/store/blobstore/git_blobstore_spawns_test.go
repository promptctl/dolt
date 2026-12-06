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

// NOTICE: this file does not exist upstream. It was added to this fork in 2026
// by Brandon Fryslie for the links-issue-tracker (`lit`) project as the
// regression test for patch 21; see README.lit-fork.md at the root of this fork.

package blobstore

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestGitBlobstore_GitProcessesBesidesBlobBytesDoNotGrowWithObjects reads and
// writes a store holding n objects, for two values of n, and counts every git
// process the blobstore starts. Moving a blob's bytes takes one process per
// blob (`cat-file blob` out, `hash-object` in); everything else - what an
// object is, how big it is, where it sits in a tree, what a commit's index
// holds - must cost the same whether the store holds two objects or twelve.
func TestGitBlobstore_GitProcessesBesidesBlobBytesDoNotGrowWithObjects(t *testing.T) {
	requireGitOnPath(t)
	if runtime.GOOS == "windows" {
		t.Skip("the spawn log is a POSIX shell shim in front of git")
	}

	few := gitProcessesBesidesBlobBytes(t, 2)
	many := gitProcessesBesidesBlobBytes(t, 12)
	require.Equal(t, few, many, "git processes other than blob reads and writes, by subcommand, for 2 objects vs 12")
	t.Logf("git processes other than blob reads and writes, by subcommand: %v", many)
}

// gitProcessesBesidesBlobBytes runs a pull-and-push shaped workload over a
// store of |n| tables and a chunked object of |n| parts, and returns how many
// git processes it started per subcommand, leaving out the ones that move a
// blob's bytes.
func gitProcessesBesidesBlobBytes(t *testing.T, n int) map[string]int {
	ctx := context.Background()
	remoteRepo, localRepo, _ := newRemoteAndLocalRepos(t, ctx)

	tables := make([]string, n)
	seed := map[string][]byte{}
	for i := range tables {
		tables[i] = fmt.Sprintf("t%02d", i)
		seed[tables[i]] = bytes.Repeat([]byte{byte('a' + i)}, 1024)
		seed[fmt.Sprintf("big/%04d", i+1)] = bytes.Repeat([]byte{byte('A' + i)}, 64)
	}
	seed["manifest"] = manifestNaming(append(append([]string(nil), tables...), "big"))
	_, err := remoteRepo.SetRefToTree(ctx, DoltDataRef, seed, "seed")
	require.NoError(t, err)

	log := spawnLog(t)

	bs, err := NewGitBlobstoreWithOptions(ctx, localRepo.GitDir, DoltDataRef, GitBlobstoreOptions{
		RemoteName: "origin",
		Identity:   testIdentity(),
	})
	require.NoError(t, err)

	// Pull-shaped: the manifest, then every table whole and by range, then a
	// chunked object by range and whole.
	_, manifestVer, err := GetBytes(ctx, bs, "manifest", AllRange)
	require.NoError(t, err)
	for _, table := range tables {
		got, _, err := GetBytes(ctx, bs, table, AllRange)
		require.NoError(t, err)
		require.Equal(t, seed[table], got)
		got, _, err = GetBytes(ctx, bs, table, NewBlobRange(10, 20))
		require.NoError(t, err)
		require.Equal(t, seed[table][10:30], got)
	}
	_, _, err = GetBytes(ctx, bs, "big", NewBlobRange(1, 3))
	require.NoError(t, err)
	big, _, err := GetBytes(ctx, bs, "big", AllRange)
	require.NoError(t, err)
	require.Len(t, big, 64*n)

	// Push-shaped: a conjoin-like concatenation of every table, n new tables,
	// and the manifest write that commits them all.
	_, err = bs.Concatenate(ctx, "cat", tables)
	require.NoError(t, err)
	written := []string{"cat", "big"}
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("n%02d", i)
		_, err := bs.Put(ctx, key, 4, bytes.NewReader([]byte(key+"!!")))
		require.NoError(t, err)
		written = append(written, key)
	}
	manifest := manifestNaming(append(written, tables...))
	_, err = bs.CheckAndPutManifest(ctx, manifestVer, manifest)
	require.NoError(t, err)

	counts := log.besidesBlobBytes(t)
	require.NoError(t, bs.Close())
	return counts
}

// manifestNaming is a V5 manifest whose table specs name |names|, so a
// manifest write keeps them and prunes everything else.
func manifestNaming(names []string) []byte {
	var b strings.Builder
	b.WriteString("5:__DOLT__:lock:root:gcgen")
	for _, name := range names {
		b.WriteString(":" + name + ":1")
	}
	return []byte(b.String())
}

type gitSpawnLog string

// spawnLog puts a git in front of the real one that records each invocation's
// leading arguments, for the rest of the test.
func spawnLog(t *testing.T) gitSpawnLog {
	t.Helper()
	realGit, err := exec.LookPath("git")
	require.NoError(t, err)
	dir := t.TempDir()
	log := filepath.Join(dir, "spawns.log")
	shim := fmt.Sprintf("#!/bin/sh\nprintf '%%s %%s %%s %%s\\n' \"$1\" \"$2\" \"$3\" \"$4\" >> %q\nexec %q \"$@\"\n", log, realGit)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "git"), []byte(shim), 0o755))
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return gitSpawnLog(log)
}

// besidesBlobBytes counts the logged git processes by subcommand, leaving out
// `cat-file blob` and `hash-object`, the two that carry a blob's bytes.
func (l gitSpawnLog) besidesBlobBytes(t *testing.T) map[string]int {
	t.Helper()
	data, err := os.ReadFile(string(l))
	require.NoError(t, err)
	counts := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		args := strings.Fields(line)
		// gitcmd starts every git as `git -c core.longpaths=true <subcommand> ...`.
		require.GreaterOrEqual(t, len(args), 3, "logged git invocation %q", line)
		// The subcommand and its first argument when that is a flag: object
		// ids and paths differ between runs, the shape of the call does not.
		sub := args[2]
		if len(args) > 3 && (strings.HasPrefix(args[3], "-") || sub == "cat-file") {
			sub += " " + args[3]
		}
		if sub == "cat-file blob" || sub == "hash-object -w" {
			continue
		}
		counts[sub]++
	}
	return counts
}
