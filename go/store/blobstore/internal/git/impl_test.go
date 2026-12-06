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
	"time"

	"github.com/dolthub/dolt/go/store/testutils/gitrepo"
)

// TestMain allows the test binary to impersonate deterministic helper commands
// in place of git for the cmdReadCloser and Runner tests. fakeGitOnPath puts it
// on PATH as "git", so gitcmd starts it with its own -c settings first.
func TestMain(m *testing.M) {
	// See https://abhinavg.net/2022/05/15/hijack-testmain/
	if os.Getenv(gitWithoutNoWriteFetchHeadEnv) != "" {
		os.Exit(runGitWithoutNoWriteFetchHead(os.Args[1:]))
	}
	if os.Getenv(fakeGitEnv) != "" {
		os.Exit(runHelper(os.Args[1:]))
	}
	os.Exit(m.Run())
}

// runHelper acts as the helper command its arguments name, after the -c
// settings gitcmd passes every git.
func runHelper(args []string) int {
	for len(args) >= 2 && args[0] == "-c" {
		args = args[2:]
	}
	if len(args) > 0 {
		switch args[0] {
		case "warnsize":
			// Stands in for a git that warns on stderr and still succeeds.
			_, _ = os.Stderr.WriteString("error: packfile objects/pack/pack-abc.pack index unavailable\n")
			_, _ = os.Stdout.WriteString("321\n")
			os.Exit(0)
		case "warnfail":
			_, _ = os.Stdout.WriteString("out\n")
			_, _ = os.Stderr.WriteString("fatal: boom\n")
			os.Exit(3)
		case "stdoutfail":
			_, _ = os.Stdout.WriteString("abc")
			os.Exit(3)
		case "yes":
			// Dies of SIGPIPE on Unix once the pipe closes. Windows has no signals,
			// so exit nonzero by hand when the write fails.
			for {
				if _, err := os.Stdout.WriteString("y\n"); err != nil {
					os.Exit(3)
				}
			}
		case "holdpipe":
			// Stands in for git's transport: records its pid, then holds the pipes it
			// inherited for a minute. It never writes to them, so nothing about the
			// read end being closed can end it early.
			if err := os.WriteFile(args[1], []byte(strconv.Itoa(os.Getpid())), 0o600); err != nil {
				os.Exit(1)
			}
			time.Sleep(time.Minute)
			os.Exit(0)
		case "orphanwait":
			// Stands in for git: spawns a "transport" holding our pipes, then stays
			// alive to be cancelled.
			exe, err := os.Executable()
			if err != nil {
				os.Exit(1)
			}
			child := exec.Command(exe, "holdpipe", args[1])
			child.Stdout = os.Stdout
			child.Stderr = os.Stderr
			if err := child.Start(); err != nil {
				os.Exit(1)
			}
			time.Sleep(time.Minute)
			os.Exit(0)
		}
	}
	_, _ = os.Stderr.WriteString("fake git: no helper command in " + strings.Join(args, " ") + "\n")
	return 2
}

// fakeGitEnv marks a process as this test binary standing in for git.
const fakeGitEnv = "DOLT_TEST_FAKE_GIT"

// realGitEnv carries the real git's path to a helper that stands in for git and
// then runs it, since PATH finds the helper itself.
const realGitEnv = "DOLT_TEST_REAL_GIT"

// fakeGitOnPath puts a copy of this test binary first on PATH as "git", so every
// git that gitcmd starts during the test is one of the helpers in TestMain. It
// returns an env entry naming the real git. gitcmd always starts the git on
// PATH, so PATH is the seam; a test that calls this cannot run in parallel.
func fakeGitOnPath(t *testing.T) string {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	src, err := os.Open(exe)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	dir := t.TempDir()
	name := "git"
	if runtime.GOOS == "windows" {
		name += ".exe"
	}
	dst, err := os.OpenFile(filepath.Join(dir, name), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o755)
	if err != nil {
		t.Fatal(err)
	}
	_, err = io.Copy(dst, src)
	if err = errors.Join(err, dst.Close()); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv(fakeGitEnv, "1")
	return realGitEnv + "=" + realGit
}

// helperCommandRunner returns a Runner whose git is this test binary, so the
// helper commands in TestMain act as the child process.
func helperCommandRunner(t *testing.T) *Runner {
	t.Helper()
	fakeGitOnPath(t)
	r, err := NewRunner(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return r
}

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
	return TreeEntry{Mode: "100644", Type: ObjectTypeBlob, OID: oid, Name: path, Size: int64(len(data))}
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
	got := map[string]int64{}
	for _, e := range entries {
		got[e.Name] = e.Size
	}
	want := map[string]int64{"empty": 0, "dir": 0, "dir/five": 5, "dir/sub": 0, "dir/sub/big": 1 << 20}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("sizes from the recursive listing: got %v, want %v", got, want)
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
		t.Fatalf("listing of the written tree:\n got %v\nwant %v", got, want)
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
	} {
		if oid, err := api.WriteTree(ctx, listing); err == nil {
			t.Errorf("%s: wrote tree %s, want an error", name, oid)
		}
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

func TestCmdReadCloser_EarlyCloseSwallowsWaitError(t *testing.T) {
	ctx := context.Background()
	r := helperCommandRunner(t)

	// A writer that never exits is still writing whenever we close, regardless of
	// pipe buffer sizes. Close waits for it, so it cannot outlive the close.
	rc, err := r.Start(ctx, RunOptions{}, "yes")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(rc, make([]byte, 16)); err != nil {
		t.Fatal(err)
	}
	if err := rc.Close(); err != nil {
		t.Fatalf("early Close must swallow the broken-pipe exit, got: %v", err)
	}
}

func TestCmdReadCloser_DrainedNonZeroExitSurfaces(t *testing.T) {
	ctx := context.Background()
	r := helperCommandRunner(t)

	rc, err := r.Start(ctx, RunOptions{}, "stdoutfail")
	if err != nil {
		t.Fatal(err)
	}
	// The read that reaches the end of a failed git's output says it failed,
	// so the output never reads as complete.
	got, err := io.ReadAll(rc)
	if err == nil {
		t.Fatal("reading a failed git's output to its end must fail, got nil")
	}
	if string(got) != "abc" {
		t.Fatalf("stdout: got %q, want %q", got, "abc")
	}

	err = rc.Close()
	if err == nil {
		t.Fatal("a non-zero exit after a full drain must surface, got nil")
	}
	var ce *CmdError
	if !errors.As(err, &ce) {
		t.Fatalf("expected a *CmdError in the chain, got %T: %v", err, err)
	}
	if ce.ExitCode != 3 {
		t.Fatalf("exit code: got %d, want 3", ce.ExitCode)
	}
}

func TestGitAPIImpl_FetchRef_SucceedsWithUnopenableFetchHead(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11904
	t.Parallel()

	ctx := context.Background()
	localRepo, _, localAPI, remoteHead := newFetchableRepos(t, ctx)
	if err := os.Mkdir(filepath.Join(localRepo.GitDir, "FETCH_HEAD"), 0o755); err != nil {
		t.Fatal(err)
	}

	if err := localAPI.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
		t.Fatalf("FetchRef failed on an unopenable FETCH_HEAD it does not need: %v", err)
	}
	requireTrackingRef(t, ctx, localAPI, remoteHead)
}

func newFetchableRepos(t *testing.T, ctx context.Context) (localRepo *gitrepo.Repo, localRunner *Runner, localAPI GitAPI, remoteHead OID) {
	t.Helper()

	remoteRepo, _, _ := newTestRepo(t, ctx)
	c1, err := remoteRepo.SetRefToTree(ctx, "refs/dolt/data", nil, "seed remote")
	if err != nil {
		t.Fatal(err)
	}

	localRepo, localRunner, localAPI = newTestRepo(t, ctx)
	if _, err := localRunner.Run(ctx, RunOptions{}, "remote", "add", "origin", remoteRepo.GitDir); err != nil {
		t.Fatal(err)
	}
	return localRepo, localRunner, localAPI, OID(c1)
}

func requireTrackingRef(t *testing.T, ctx context.Context, api GitAPI, want OID) {
	t.Helper()

	got, ok, err := api.TryResolveRefCommit(ctx, "refs/dolt/remotes/origin/data")
	if err != nil {
		t.Fatal(err)
	}
	if !ok || got != want {
		t.Fatalf("tracking ref: got %q (found %v), want %q", got, ok, want)
	}
}

func TestGitAPIImpl_FetchRef_FallsBackOnGitWithoutNoWriteFetchHead(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/11904
	ctx := context.Background()
	localRepo, _, _, remoteHead := newFetchableRepos(t, ctx)
	realGit := fakeGitOnPath(t)
	r, err := NewRunner(localRepo.GitDir)
	if err != nil {
		t.Fatal(err)
	}
	api := NewGitAPIImpl(r.WithExtraEnv(gitWithoutNoWriteFetchHeadEnv+"=1", realGit))

	for i := 0; i < 2; i++ {
		if err := api.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
			t.Fatalf("FetchRef %d with git lacking --no-write-fetch-head: %v", i+1, err)
		}
	}
	requireTrackingRef(t, ctx, api, remoteHead)
}

// gitWithoutNoWriteFetchHeadEnv makes the test act as git without the flag.
const gitWithoutNoWriteFetchHeadEnv = "DOLT_TEST_GIT_WITHOUT_NO_WRITE_FETCH_HEAD"

// runGitWithoutNoWriteFetchHead acts as git without the flag. It rejects
// --no-write-fetch-head and runs real git for other arguments.
func runGitWithoutNoWriteFetchHead(args []string) int {
	for _, a := range args {
		if a == "--no-write-fetch-head" {
			if _, err := os.Stderr.WriteString("error: unknown option `no-write-fetch-head'\n"); err != nil {
				return 1
			}
			return gitUsageExitCode
		}
	}
	cmd := exec.Command(os.Getenv(realGitEnv), args...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Run(); err != nil {
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		return 1
	}
	return 0
}

func TestGitAPIImpl_FetchRef_DoesNotAutoRepack(t *testing.T) {
	// https://github.com/dolthub/dolt/issues/12488
	t.Parallel()

	ctx := context.Background()
	localRepo, localRunner, _, remoteHead := newFetchableRepos(t, ctx)

	// Leave the repository due for a repack once the fetch lands: one pack already
	// present, the fetch kept as a second, and a limit of one. Maintenance runs in
	// the foreground so that its trace is complete when the fetch returns.
	if _, err := localRepo.SetRefToTree(ctx, "refs/heads/local", nil, "seed local"); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"repack"},
		{"config", "gc.autoPackLimit", "1"},
		{"config", "fetch.unpackLimit", "1"},
		{"config", "gc.autoDetach", "false"},
		{"config", "maintenance.autoDetach", "false"},
	} {
		if _, err := localRunner.Run(ctx, RunOptions{}, args...); err != nil {
			t.Fatal(err)
		}
	}

	trace := filepath.Join(t.TempDir(), "trace")
	api := NewGitAPIImpl(localRunner.WithExtraEnv("GIT_TRACE2_EVENT=" + trace))
	if err := api.FetchRef(ctx, "origin", "refs/dolt/data", "refs/dolt/remotes/origin/data"); err != nil {
		t.Fatal(err)
	}
	requireTrackingRef(t, ctx, api, remoteHead)

	b, err := os.ReadFile(trace)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), `"fetch"`) {
		t.Fatalf("trace does not record the fetch:\n%s", b)
	}
	// Older gits still launch "gc --auto" here, which gc.auto=0 makes a no-op, so
	// look for the repack rather than for the launch.
	if strings.Contains(string(b), `"repack"`) {
		t.Fatalf("fetch repacked the repository:\n%s", b)
	}
}
