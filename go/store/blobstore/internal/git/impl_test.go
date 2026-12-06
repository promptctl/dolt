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

package git

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
)

func testAuthor() *Identity {
	return &Identity{Name: "gitapi test", Email: "gitapi@test.invalid"}
}

// blobEntry hashes |data| into a blob and returns its listing entry at |path|.
func blobEntry(t *testing.T, ctx context.Context, api GitAPI, path string, data []byte) TreeEntry {
	t.Helper()
	oid, err := api.HashObject(ctx, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}
	return TreeEntry{Mode: "100644", Type: ObjectTypeBlob, OID: oid, Name: path, Size: uint64(len(data))}
}

// files keeps the entries of a recursive listing that are not trees.
func files(entries []TreeEntry) []TreeEntry {
	var out []TreeEntry
	for _, e := range entries {
		if e.Type != ObjectTypeTree {
			out = append(out, e)
		}
	}
	return out
}

func newTestRepo(t *testing.T, ctx context.Context) (*gitrepo.Repo, *Runner, GitAPI) {
	t.Helper()

	repoDir := filepath.Join(t.TempDir(), "repo.git")
	repo, err := gitrepo.InitBare(ctx, repoDir)
	if err != nil {
		t.Fatal(err)
	}
	r, err := NewRunner(repo.GitDir)
	if err != nil {
		t.Fatal(err)
	}
	return repo, r, NewGitAPIImpl(r)
}

func TestGitAPIImpl_HashObject_RoundTrip(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	want := []byte("hello dolt\n")
	oid, err := api.HashObject(ctx, bytes.NewReader(want))
	if err != nil {
		t.Fatal(err)
	}
	if oid == "" {
		t.Fatalf("expected non-empty oid")
	}

	rc, err := api.BlobReader(ctx, oid)
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close()

	got, err := io.ReadAll(rc)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("blob mismatch: got %q, want %q", string(got), string(want))
	}
}

func TestGitAPIImpl_HashObject_Empty(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	oid, err := api.HashObject(ctx, bytes.NewReader(nil))
	if err != nil {
		t.Fatal(err)
	}
	if oid == "" {
		t.Fatalf("expected non-empty oid")
	}
}

// A listing says each blob's size in bytes, an empty blob's included, and no
// size for a tree.
// A recursive listing names every file and directory by its full path, and
// says each blob's size in bytes, an empty blob's included, and none for a tree.
func TestGitAPIImpl_ListingsCarryBlobSizes(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	treeOID, err := api.WriteTree(ctx, []TreeEntry{
		blobEntry(t, ctx, api, "dir/five", []byte("12345")),
		blobEntry(t, ctx, api, "dir/sub/big", bytes.Repeat([]byte("x"), 1<<20)),
		blobEntry(t, ctx, api, "empty", nil),
	})
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "sizes", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	entries, err := api.ListTreeRecursive(ctx, commitOID)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, e := range entries {
		got[e.Name] = e.Size
	}
	want := map[string]uint64{"empty": 0, "dir": 0, "dir/five": 5, "dir/sub": 0, "dir/sub/big": 1 << 20}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sizes from the recursive listing: got %v, want %v", got, want)
	}
}

func TestGitAPIImpl_ListTreeRecursive_AnEmptyTreeListsNothing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	treeOID, err := api.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "empty", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	entries, err := api.ListTreeRecursive(ctx, commitOID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("an empty tree listed %v", entries)
	}
}

func TestGitAPIImpl_ResolveRefCommit_Missing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	_, err := api.ResolveRefCommit(ctx, "refs/does/not/exist")
	if err == nil {
		t.Fatalf("expected error")
	}
	var rnf *RefNotFoundError
	if !errors.As(err, &rnf) {
		t.Fatalf("expected RefNotFoundError, got %T: %v", err, err)
	}
}

func TestGitAPIImpl_ResolveRefCommit_Exists(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	treeOID, err := api.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	ref := "refs/test/resolve-ref"
	if err := api.UpdateRef(ctx, ref, commitOID, "set"); err != nil {
		t.Fatal(err)
	}
	got, err := api.ResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if got != commitOID {
		t.Fatalf("ref mismatch: got %q, want %q", got, commitOID)
	}
}

// WriteTree writes the tree a listing describes: listing that tree gives back
// the same files, byte for byte in their names, whatever characters a name
// holds.
func TestGitAPIImpl_WriteTree_ListingRoundTrips(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	want := []TreeEntry{
		blobEntry(t, ctx, api, "a\n0 0000000000000000000000000000000000000000 0\tmanifest", []byte("newline")),
		blobEntry(t, ctx, api, "dir/sub/x.txt", []byte("x")),
		blobEntry(t, ctx, api, "manifest", []byte("m")),
		blobEntry(t, ctx, api, "q\\101\"", []byte("quote")),
		blobEntry(t, ctx, api, "\"q\\101\"", []byte("leading quote")),
		blobEntry(t, ctx, api, "tab\there", []byte("tab")),
	}
	slices.SortFunc(want, func(a, b TreeEntry) int { return strings.Compare(a.Name, b.Name) })
	treeOID, err := api.WriteTree(ctx, want)
	if err != nil {
		t.Fatal(err)
	}
	commitOID, err := api.CommitTree(ctx, treeOID, nil, "round trip", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	entries, err := api.ListTreeRecursive(ctx, commitOID)
	if err != nil {
		t.Fatal(err)
	}
	if got := files(entries); !reflect.DeepEqual(got, want) {
		t.Fatalf("listing of the written tree:\n got %q\nwant %q", got, want)
	}
}

// git settles a path conflict in an index by silently dropping one side, so
// WriteTree refuses any listing no tree can hold.
func TestGitAPIImpl_WriteTree_RefusesAListingNoTreeCanHold(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	file := func(path string) TreeEntry { return blobEntry(t, ctx, api, path, []byte(path)) }
	for name, listing := range map[string][]TreeEntry{
		"a file beneath a file":    {file("a"), file("a/b.txt")},
		"a file above a file":      {file("x/y/z"), file("x")},
		"a path listed twice":      {file("k"), file("k")},
		"a directory in a listing": {{Mode: "040000", Type: ObjectTypeTree, OID: file("d").OID, Name: "d"}},
		"an absolute path":         {file("/a")},
		"an empty segment":         {file("a//b")},
		"a dot segment":            {file("a/./b")},
		"a dot-dot segment":        {file("../a")},
		"an empty path":            {file("")},
		"a .git segment":           {file("a/.git/b")},
		"a .git spelled in caps":   {file(".GIT")},
		"a .git by its 8.3 name":   {file("git~1/x")},
		"a NUL in a name":          {file("a\x00" + "100644 blob " + string(file("b").OID) + "\tb")},
	} {
		if oid, err := api.WriteTree(ctx, listing); err == nil {
			t.Errorf("%s: wrote tree %s, want an error", name, oid)
		}
	}
}

// The names git refuses as ".git" are refused even where the repository's own
// config would let them through.
func TestGitAPIImpl_WriteTree_RefusesADotGitWhateverTheConfigSays(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, r, api := newTestRepo(t, ctx)
	for _, key := range []string{"core.protectNTFS", "core.protectHFS"} {
		if _, err := r.Run(ctx, RunOptions{}, "config", key, "false"); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"git~1/x", ".git /x"} {
		if oid, err := api.WriteTree(ctx, []TreeEntry{blobEntry(t, ctx, api, name, []byte("x"))}); err == nil {
			t.Errorf("%q: wrote tree %s, want an error", name, oid)
		}
	}
}

// The ids git prints are its stdout alone: a warning it prints on stderr as
// it writes an object, a tree, or a commit is not part of the id.
func TestGitAPIImpl_AWarningOnStderrIsNotPartOfAnID(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the warning comes from a POSIX shell shim in front of git")
	}
	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)
	data := []byte("warned about")
	want, err := api.HashObject(ctx, bytes.NewReader(data))
	if err != nil {
		t.Fatal(err)
	}

	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	shim := fmt.Sprintf("#!/bin/sh\necho 'warning: something to say' >&2\nexec %q \"$@\"\n", realGit)
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(shim), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	oid, err := api.HashObject(ctx, bytes.NewReader(data))
	if err != nil || oid != want {
		t.Fatalf("hash-object with a warning: got %q, %v; want %q", oid, err, want)
	}
	entry := TreeEntry{Mode: "100644", Type: ObjectTypeBlob, OID: oid, Name: "f", Size: uint64(len(data))}
	tree, err := api.WriteTree(ctx, []TreeEntry{entry})
	if err != nil {
		t.Fatalf("write-tree with a warning: %v", err)
	}
	commit, err := api.CommitTree(ctx, tree, nil, "warned", testAuthor())
	if err != nil {
		t.Fatalf("commit-tree with a warning: %v", err)
	}
	entries, err := api.ListTreeRecursive(ctx, commit)
	if err != nil || !reflect.DeepEqual(entries, []TreeEntry{entry}) {
		t.Fatalf("listing of the commit: got %v, %v; want %v", entries, err, []TreeEntry{entry})
	}
}

func TestParseLsTree_RefusesOutputThatIsNotAListing(t *testing.T) {
	entry := "100644 blob e69de29bb2d1d6434b8b29ae775ad8c2e48c5391       0\tfile.txt"
	for name, out := range map[string]string{
		"a last entry with no NUL":  entry + "\x00" + entry,
		"text after the last entry": entry + "\x00warning: something\n",
	} {
		if entries, err := parseLsTree([]byte(out)); err == nil {
			t.Errorf("%s: parsed %v, want an error", name, entries)
		}
	}
	tooBig := "100644 blob e69de29bb2d1d6434b8b29ae775ad8c2e48c5391 18446744073709551616\tbig"
	if entries, err := parseLsTree([]byte(tooBig + "\x00")); !errors.Is(err, strconv.ErrRange) {
		t.Errorf("a size past MaxUint64: parsed %v, %v; want an out-of-range error", entries, err)
	}
	entries, err := parseLsTree([]byte(entry + "\x00" + entry + "\x00"))
	if err != nil || len(entries) != 2 {
		t.Fatalf("a whole listing: got %v, %v; want two entries", entries, err)
	}
}

func TestGitAPIImpl_UpdateRef_And_CAS(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, _, api := newTestRepo(t, ctx)

	// Create two commits on the same tree.
	treeOID, err := api.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := api.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := api.CommitTree(ctx, treeOID, nil, "c2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		// Extremely unlikely, but avoid flaky tests if git ends up producing identical commits.
		// In that case, ensure c2 differs by changing the message again.
		c2, err = api.CommitTree(ctx, treeOID, nil, "c2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if c1 == c2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	ref := "refs/test/gitapi"
	if err := api.UpdateRef(ctx, ref, c1, "set c1"); err != nil {
		t.Fatal(err)
	}
	got, ok, err := api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("expected ref to exist")
	}
	if got != c1 {
		t.Fatalf("ref mismatch: got %q, want %q", got, c1)
	}

	// CAS update from c1 -> c2 succeeds.
	if err := api.UpdateRefCAS(ctx, ref, c2, c1, "cas to c2"); err != nil {
		t.Fatal(err)
	}
	got, ok, err = api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != c2 {
		t.Fatalf("ref mismatch after cas: ok=%v got=%q want=%q", ok, got, c2)
	}

	// CAS update with stale old oid fails.
	err = api.UpdateRefCAS(ctx, ref, c1, c1, "stale cas") // old oid should be c2 now, not c1.
	if err == nil {
		t.Fatalf("expected cas mismatch error")
	}
	// Ensure ref still points to c2 after failure.
	got, ok, err = api.TryResolveRefCommit(ctx, ref)
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != c2 {
		t.Fatalf("ref changed unexpectedly: ok=%v got=%q want=%q", ok, got, c2)
	}
}

func TestGitAPIImpl_FetchRef_ForcedUpdatesTrackingRef(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	// Create two commits on the same tree in the remote.
	treeOID, err := remoteAPI.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	c1, err := remoteAPI.CommitTree(ctx, treeOID, nil, "c1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	c2, err := remoteAPI.CommitTree(ctx, treeOID, nil, "c2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if c1 == c2 {
		c2, err = remoteAPI.CommitTree(ctx, treeOID, nil, "c2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if c1 == c2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	remoteDataRef := "refs/dolt/data"
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, c2, "seed remote"); err != nil {
		t.Fatal(err)
	}

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err = localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	dstRef := "refs/dolt/remotes/origin/data"
	if err := localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef); err != nil {
		t.Fatal(err)
	}
	got, err := localAPI.ResolveRefCommit(ctx, dstRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != c2 {
		t.Fatalf("tracking ref mismatch: got %q, want %q", got, c2)
	}

	// Rewind the remote ref to c1 and ensure a subsequent fetch forces the tracking ref backwards.
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, c1, "rewind remote"); err != nil {
		t.Fatal(err)
	}
	if err := localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef); err != nil {
		t.Fatal(err)
	}
	got, err = localAPI.ResolveRefCommit(ctx, dstRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != c1 {
		t.Fatalf("tracking ref mismatch after rewind: got %q, want %q", got, c1)
	}
}

func TestGitAPIImpl_FetchRef_MissingRemoteRefReturnsRefNotFound(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, _ := newTestRepo(t, ctx)

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	remoteDataRef := "refs/dolt/data"
	dstRef := "refs/dolt/remotes/origin/data"
	err = localAPI.FetchRef(ctx, "origin", remoteDataRef, dstRef)
	if err == nil {
		t.Fatalf("expected error")
	}
	var rnf *RefNotFoundError
	if !errors.As(err, &rnf) {
		t.Fatalf("expected RefNotFoundError, got %T: %v", err, err)
	}
	if rnf.Ref != remoteDataRef {
		t.Fatalf("expected missing ref %q, got %q", remoteDataRef, rnf.Ref)
	}
}

func TestGitAPIImpl_PushRefWithLease_SucceedsThenRejectsStaleLease(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	// Seed remote ref with r1, then later advance to r2.
	treeOID, err := remoteAPI.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	r1, err := remoteAPI.CommitTree(ctx, treeOID, nil, "r1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	r2, err := remoteAPI.CommitTree(ctx, treeOID, nil, "r2", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if r1 == r2 {
		r2, err = remoteAPI.CommitTree(ctx, treeOID, nil, "r2b", testAuthor())
		if err != nil {
			t.Fatal(err)
		}
		if r1 == r2 {
			t.Fatalf("expected distinct commit oids")
		}
	}

	remoteDataRef := "refs/dolt/data"
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, r1, "seed remote"); err != nil {
		t.Fatal(err)
	}

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err = localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create a local commit l1 and set local refs/dolt/data to it (src ref for push).
	localTree, err := localAPI.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := localAPI.CommitTree(ctx, localTree, nil, "l1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}
	if err := localAPI.UpdateRef(ctx, remoteDataRef, l1, "set local src"); err != nil {
		t.Fatal(err)
	}

	// Lease matches remote (r1) -> push should succeed and overwrite remoteDataRef to l1.
	if err := localAPI.PushRefWithLease(ctx, "origin", remoteDataRef, remoteDataRef, r1); err != nil {
		t.Fatal(err)
	}
	got, err := remoteAPI.ResolveRefCommit(ctx, remoteDataRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != l1 {
		t.Fatalf("remote ref mismatch after push: got %q, want %q", got, l1)
	}

	// Advance remote to r2, then attempt a stale-lease push expecting r1 -> should fail and not clobber r2.
	if err := remoteAPI.UpdateRef(ctx, remoteDataRef, r2, "advance remote"); err != nil {
		t.Fatal(err)
	}
	err = localAPI.PushRefWithLease(ctx, "origin", remoteDataRef, remoteDataRef, r1)
	if err == nil {
		t.Fatalf("expected stale lease push to fail")
	}
	got, err = remoteAPI.ResolveRefCommit(ctx, remoteDataRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != r2 {
		t.Fatalf("remote ref changed unexpectedly on stale lease: got %q, want %q", got, r2)
	}
}

func TestGitAPIImpl_PushRefWithLease_CreatesWhenMissing(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	remoteRepo, _, remoteAPI := newTestRepo(t, ctx)

	_, localRunner, localAPI := newTestRepo(t, ctx)
	_, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}

	// Create a local commit l1 and set local refs/dolt/data to it (src ref for push).
	treeOID, err := localAPI.WriteTree(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := localAPI.CommitTree(ctx, treeOID, nil, "l1", testAuthor())
	if err != nil {
		t.Fatal(err)
	}

	srcRef := "refs/dolt/data"
	if err := localAPI.UpdateRef(ctx, srcRef, l1, "set local src"); err != nil {
		t.Fatal(err)
	}

	// Remote ref is missing. Push with an empty expected OID should create it.
	if err := localAPI.PushRefWithLease(ctx, "origin", srcRef, srcRef, ""); err != nil {
		t.Fatal(err)
	}

	got, err := remoteAPI.ResolveRefCommit(ctx, srcRef)
	if err != nil {
		t.Fatal(err)
	}
	if got != l1 {
		t.Fatalf("remote ref mismatch after bootstrap push: got %q, want %q", got, l1)
	}
}
