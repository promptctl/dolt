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

package env

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNormalizeGitRemoteUrl(t *testing.T) {
	t.Run("empty not recognized", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("")
		require.NoError(t, err)
		require.False(t, ok)
		require.Empty(t, got)
	})

	t.Run("explicit git+https keeps scheme", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("git+https://example.com/org/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+https://example.com/org/repo.git", got)
	})

	t.Run("https .git becomes git+https", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("https://example.com/org/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+https://example.com/org/repo.git", got)
	})

	t.Run("scp-style relative becomes git+ssh with dot marker", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("git@github.com:org/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+ssh://git@github.com/./org/repo.git", got)
	})

	t.Run("scp-style absolute becomes git+ssh without dot marker", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("git@host:/abs/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+ssh://git@host/abs/repo.git", got)
	})

	t.Run("schemeless host/path defaults to git+https", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("github.com/org/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+https://github.com/org/repo.git", got)
	})

	t.Run("local absolute path becomes git+file", func(t *testing.T) {
		p := filepath.ToSlash(filepath.Join(t.TempDir(), "remote.git"))
		got, ok, err := NormalizeGitRemoteUrl(p)
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+file://"+p, got)
	})

	t.Run("rooted path becomes git+file on the current volume", func(t *testing.T) {
		// On Windows a path rooted at a separator has no volume; Abs supplies the current drive's.
		wd, err := os.Getwd()
		require.NoError(t, err)
		got, ok, err := NormalizeGitRemoteUrl("/srv/git/repo.git")
		require.NoError(t, err)
		require.True(t, ok)
		require.Equal(t, "git+file://"+filepath.ToSlash(filepath.VolumeName(wd))+"/srv/git/repo.git", got)
	})

	t.Run("non .git url not recognized", func(t *testing.T) {
		got, ok, err := NormalizeGitRemoteUrl("https://example.com/not-git")
		require.NoError(t, err)
		require.False(t, ok)
		require.Empty(t, got)
	})
}
