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
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"hash"
	"slices"
	"strings"
)

// TreeOID is the id of the tree object whose entries are |entries|, each Name
// a base name: what `git mktree` would write, computed without a git. The
// entries' ids say the repository's object format, SHA-1 or SHA-256.
func TreeOID(entries []TreeEntry) (OID, error) {
	if len(entries) == 0 {
		return "", fmt.Errorf("git tree id: an empty tree has no entry to say the object format")
	}
	newHash, err := objectFormat(entries[0].OID)
	if err != nil {
		return "", err
	}
	// git orders a tree's entries by name, a subtree's name as if it ended
	// in "/".
	sorted := slices.Clone(entries)
	slices.SortFunc(sorted, func(a, b TreeEntry) int { return strings.Compare(treeSortName(a), treeSortName(b)) })

	var body bytes.Buffer
	for _, e := range sorted {
		if e.Name == "" || strings.ContainsAny(e.Name, "/\x00") {
			return "", fmt.Errorf("git tree id: %q is not a base name", e.Name)
		}
		raw, err := hex.DecodeString(e.OID.String())
		if err != nil || len(raw) != newHash().Size() {
			return "", fmt.Errorf("git tree id: %q has the id %q, not one of the tree's object format", e.Name, e.OID)
		}
		// A tree object spells a subtree's mode without ls-tree's leading zero.
		fmt.Fprintf(&body, "%s %s\x00", strings.TrimPrefix(e.Mode, "0"), e.Name)
		body.Write(raw)
	}
	h := newHash()
	fmt.Fprintf(h, "tree %d\x00", body.Len())
	h.Write(body.Bytes())
	return OID(hex.EncodeToString(h.Sum(nil))), nil
}

// objectFormat is the hash of the object format |oid| belongs to, told by its
// length.
func objectFormat(oid OID) (func() hash.Hash, error) {
	switch len(oid) {
	case 2 * sha1.Size:
		return sha1.New, nil
	case 2 * sha256.Size:
		return sha256.New, nil
	default:
		return nil, fmt.Errorf("git tree id: %q is neither a SHA-1 nor a SHA-256 object id", oid)
	}
}

func treeSortName(e TreeEntry) string {
	if e.Type == ObjectTypeTree {
		return e.Name + "/"
	}
	return e.Name
}
