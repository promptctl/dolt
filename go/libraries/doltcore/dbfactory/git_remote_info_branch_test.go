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

package dbfactory

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/dolthub/dolt/go/store/blobstore"
)

// remoteRefs is every ref the bare git repository behind the git+file URL |urlStr| holds.
func remoteRefs(t *testing.T, urlStr string) []string {
	t.Helper()
	out, err := exec.Command("git", "--git-dir", strings.TrimPrefix(urlStr, "git+file://"), "for-each-ref", "--format=%(refname)").Output()
	require.NoError(t, err)
	return strings.Fields(string(out))
}

// A push through a git remote opened with DisableGitRemoteInfoBranchParam leaves the remote holding
// the data ref beside what it held before, and no info branch, even when the environment names one.
func TestAGitRemoteOpenedWithoutTheInfoBranchPushesOnlyItsData(t *testing.T) {
	infoBranch := "refs/heads/" + blobstore.DefaultInfoBranch
	for _, tc := range []struct {
		name     string
		disabled bool
		env      string // DOLT_REMOTE_INFO_BRANCH, unset when empty
		want     []string
	}{
		{name: "default pushes the info branch", want: []string{"refs/dolt/data", infoBranch, "refs/heads/main"}},
		{name: "disabled", disabled: true, want: []string{"refs/dolt/data", "refs/heads/main"}},
		{name: "disabled outranks the environment", disabled: true, env: "named-by-env", want: []string{"refs/dolt/data", "refs/heads/main"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.env != "" {
				t.Setenv(blobstore.InfoBranchEnvVar, tc.env)
			}
			ctx := context.Background()
			f := newGitRemoteFixture(t, ctx)
			if tc.disabled {
				f.params[DisableGitRemoteInfoBranchParam] = struct{}{}
			}
			db, cs := f.open(t, ctx)
			commitOneChunk(t, ctx, cs)
			require.NoError(t, db.Close())
			require.Equal(t, tc.want, remoteRefs(t, f.urlStr))
		})
	}
}
