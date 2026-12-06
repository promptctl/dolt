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
	"context"
	"io"
)

// ObjectType is a git object type returned by plumbing (e.g. "blob", "tree").
type ObjectType string

// The types a tree entry can have: a file, a directory, or a submodule (a gitlink).
const (
	ObjectTypeBlob   ObjectType = "blob"
	ObjectTypeTree   ObjectType = "tree"
	ObjectTypeCommit ObjectType = "commit"
)

// GitAPI defines the git plumbing operations needed by GitBlobstore. It includes both
// read and write operations to allow swapping implementations (e.g. git CLI vs a Go git
// library) while keeping callers stable.
type GitAPI interface {
	// TryResolveRefCommit resolves |ref| to a commit OID. Returns ok=false if the ref does not exist.
	TryResolveRefCommit(ctx context.Context, ref string) (oid OID, ok bool, err error)

	// ResolveRefCommit resolves |ref| to a commit OID, returning RefNotFoundError if missing.
	ResolveRefCommit(ctx context.Context, ref string) (OID, error)

	// ListTreeRecursive lists all entries under |commit|'s root tree recursively.
	// Returned entries include both blobs and trees, and each entry Name is the full
	// path from the root (e.g. "dir/file.txt", "dir/sub").
	ListTreeRecursive(ctx context.Context, commit OID) ([]TreeEntry, error)

	// BlobReader returns a reader for blob contents.
	BlobReader(ctx context.Context, oid OID) (io.ReadCloser, error)

	// HashObject writes a new blob object for the provided contents and returns its OID.
	// Equivalent plumbing:
	//   GIT_DIR=... git hash-object -w --stdin
	HashObject(ctx context.Context, contents io.Reader) (OID, error)

	// WriteTree writes the tree whose recursive listing of non-tree entries
	// is |entries|, each Name a full path, and returns its oid. It fails if
	// two entries share a path or one lies beneath another, a listing no tree
	// can hold. Equivalent plumbing, on a fresh index:
	//   GIT_DIR=... GIT_INDEX_FILE=<new> git update-index -z --index-info
	//   GIT_DIR=... GIT_INDEX_FILE=<new> git write-tree
	WriteTree(ctx context.Context, entries []TreeEntry) (OID, error)

	// CommitTree creates a commit object from |tree| with optional |parent| and returns its oid.
	// Equivalent plumbing:
	//   GIT_DIR=... git commit-tree <tree> [-p <parent>] -m <message>
	CommitTree(ctx context.Context, tree OID, parent *OID, message string, author *Identity) (OID, error)

	// UpdateRefCAS atomically updates |ref| from |old| to |new|.
	// Equivalent plumbing:
	//   GIT_DIR=... git update-ref -m <msg> <ref> <new> <old>
	UpdateRefCAS(ctx context.Context, ref string, newOID OID, oldOID OID, msg string) error

	// UpdateRef updates |ref| to |new| without a compare-and-swap.
	// Equivalent plumbing:
	//   GIT_DIR=... git update-ref -m <msg> <ref> <new>
	UpdateRef(ctx context.Context, ref string, newOID OID, msg string) error

	// FetchRef fetches |srcRef| from |remote| and updates |dstRef| in the local repo.
	// It is expected to force-update (tracking refs follow remote truth).
	// Equivalent plumbing:
	//   GIT_DIR=... git fetch <remote> +<srcRef>:<dstRef>
	FetchRef(ctx context.Context, remote string, srcRef string, dstRef string) error

	// RevListCount returns the number of commits reachable from |oid| (inclusive),
	// counting at most |maxCount| commits. Pass 0 for unlimited.
	// Equivalent plumbing:
	//   GIT_DIR=... git rev-list --count [--max-count=N] <oid>
	RevListCount(ctx context.Context, oid OID, maxCount int) (int, error)

	// PushRefWithLease pushes |srcRef| to |dstRef| on |remote|, but only if the remote's |dstRef|
	// equals |expectedDstOID| (force-with-lease). If |expectedDstOID| is empty, it enforces that
	// the remote |dstRef| is missing (bootstrap / create-if-missing semantics).
	// Equivalent plumbing: GIT_DIR=... git push --force-with-lease=<dstRef>:<expectedDstOID> <remote> <srcRef>:<dstRef>
	PushRefWithLease(ctx context.Context, remote string, srcRef string, dstRef string, expectedDstOID OID) error

	// ForcePushRef force-pushes |srcRef| to |dstRef| on |remote| unconditionally.
	// Equivalent plumbing: GIT_DIR=... git push --force <remote> <srcRef>:<dstRef>
	ForcePushRef(ctx context.Context, remote, srcRef, dstRef string) error
}

// TreeEntry is one entry of a git tree listing, as `git ls-tree -l` prints it.
type TreeEntry struct {
	Mode string
	Type ObjectType
	OID  OID
	Name string
	// Size is a blob's size in bytes, as the listing that found it says. It is
	// zero for every other type.
	Size int64
}

// Identity represents git author/committer metadata. A future implementation may set
// this via environment variables (GIT_AUTHOR_NAME, etc.).
type Identity struct {
	Name  string
	Email string
}
