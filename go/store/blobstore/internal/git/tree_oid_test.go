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
// by Brandon Fryslie for the links-issue-tracker (`lit`) project; see the
// patch ledger README.lit-fork.md at the root of this fork points to.

package git

import (
	"context"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TreeOID names the tree git writes for the same entries, in either object
// format, whatever order the entries come in.
func TestTreeOID_IsTheIdGitWrites(t *testing.T) {
	for _, format := range []string{"sha1", "sha256"} {
		t.Run(format, func(t *testing.T) {
			ctx := context.Background()
			gitDir := filepath.Join(t.TempDir(), "repo.git")
			if out, err := exec.Command("git", "init", "--bare", "--object-format="+format, gitDir).CombinedOutput(); err != nil {
				t.Fatalf("git init: %v: %s", err, out)
			}
			r, err := NewRunner(gitDir)
			if err != nil {
				t.Fatal(err)
			}
			api := NewGitAPIImpl(r)

			// "sub" sorts after "sub-a" in a tree, as "sub/" would.
			listing := []TreeEntry{
				blobEntry(t, ctx, api, "0002", []byte("two")),
				blobEntry(t, ctx, api, "0001", []byte("one")),
				blobEntry(t, ctx, api, "sub/x", []byte("x")),
				blobEntry(t, ctx, api, "sub-a", []byte("a")),
			}
			treeOID, err := api.WriteTree(ctx, listing)
			if err != nil {
				t.Fatal(err)
			}
			commit, err := api.CommitTree(ctx, treeOID, nil, "tree id", testAuthor())
			if err != nil {
				t.Fatal(err)
			}
			entries, err := api.ListTreeRecursive(ctx, commit)
			if err != nil {
				t.Fatal(err)
			}
			var root []TreeEntry
			for i := len(entries) - 1; i >= 0; i-- {
				if !strings.Contains(entries[i].Name, "/") {
					root = append(root, entries[i])
				}
			}

			got, err := TreeOID(root)
			if err != nil {
				t.Fatal(err)
			}
			if got != treeOID {
				t.Fatalf("TreeOID of %v = %s, git wrote %s", root, got, treeOID)
			}
		})
	}
}

func TestTreeOID_RefusesWhatNoTreeEntryCanBe(t *testing.T) {
	sha1OID := OID(strings.Repeat("a", 40))
	blob := func(name string, oid OID) TreeEntry {
		return TreeEntry{Mode: "100644", Type: ObjectTypeBlob, OID: oid, Name: name}
	}
	for name, entries := range map[string][]TreeEntry{
		"no entries":           nil,
		"a path, not a name":   {blob("a/b", sha1OID)},
		"an empty name":        {blob("", sha1OID)},
		"an id of no format":   {blob("a", "abc")},
		"ids of two formats":   {blob("a", sha1OID), blob("b", OID(strings.Repeat("b", 64)))},
		"an id that isn't hex": {blob("a", OID(strings.Repeat("z", 40)))},
	} {
		if oid, err := TreeOID(entries); err == nil {
			t.Errorf("%s: got tree id %s, want an error", name, oid)
		}
	}
}
