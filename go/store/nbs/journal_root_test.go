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

// NOTICE (Apache License 2.0, section 4(b)): this file was added in 2026 by
// Brandon Fryslie for the links-issue-tracker (`lit`) project. It is not part
// of upstream github.com/dolthub/dolt. What it pins, and why, is recorded in
// the patch ledger that README.lit-fork.md at the root of this fork points to.

package nbs

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	dherrors "github.com/dolthub/dolt/go/libraries/utils/errors"
	"github.com/dolthub/dolt/go/store/chunks"
	"github.com/dolthub/dolt/go/store/hash"
	"github.com/dolthub/dolt/go/store/types"
)

// commitTestChunk commits one new chunk to an open store as its root.
func commitTestChunk(t *testing.T, st *NomsBlockStore, seed byte) chunks.Chunk {
	t.Helper()
	ctx := context.Background()
	c := chunks.NewChunk([]byte{seed, 'r', 'o', 'o', 't'})
	require.NoError(t, st.Put(ctx, c, noopGetAddrs))
	last, err := st.Root(ctx)
	require.NoError(t, err)
	ok, err := st.Commit(ctx, c.Hash(), last)
	require.NoError(t, err)
	require.True(t, ok)
	return c
}

func requireRoot(t *testing.T, st *NomsBlockStore, want hash.Hash) {
	t.Helper()
	root, err := st.Root(context.Background())
	require.NoError(t, err)
	assert.Equal(t, want, root)
}

// TestJournalHoldsARootItsManifestDoesNot pins that a root commit reaches the
// journal alone. The backing manifest keeps the root of its last table-set
// write, and every open reads the journal's root over it.
func TestJournalHoldsARootItsManifestDoesNot(t *testing.T) {
	dir := t.TempDir()
	writeTestJournalingStore(t, dir, 4)
	before := readFileState(t, dir)

	st := openTestJournalingStoreWithLock(t, dir, JournalLockOrFail)
	waitPastMtimeGranularity()
	var latest chunks.Chunk
	for seed := byte(0); seed < 3; seed++ {
		latest = commitTestChunk(t, st, seed)
	}
	require.NoError(t, st.Close())

	after := readFileState(t, dir)
	assert.Equal(t, before[manifestFileName].data, after[manifestFileName].data, "manifest bytes")
	assert.True(t, before[manifestFileName].mtime.Equal(after[manifestFileName].mtime), "the manifest was written")

	for _, tc := range []struct {
		name string
		lock JournalLock
	}{
		{"a writable open", JournalLockOrFail},
		{"a read-only open", JournalReadOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := openTestJournalingStoreWithLock(t, dir, tc.lock)
			defer func() { require.NoError(t, st.Close()) }()
			requireRoot(t, st, latest.Hash())
			got, err := st.Get(context.Background(), latest.Hash())
			require.NoError(t, err)
			assert.Equal(t, latest.Data(), got.Data())
		})
	}
}

// TestWritableOpenOfACleanJournalLeavesItAlone pins that an open with no tail to
// repair and no table set to record writes neither the journal nor the
// manifest, where a journal with a tail to cut is repaired.
func TestWritableOpenOfACleanJournalLeavesItAlone(t *testing.T) {
	dir := t.TempDir()
	written := writeTestJournalingStore(t, dir, 8)
	openAndClose := func(t *testing.T) {
		t.Helper()
		st := openTestJournalingStoreWithLock(t, dir, JournalLockOrFail)
		requireRoot(t, st, written[len(written)-1].Hash())
		require.NoError(t, st.Close())
	}

	before := readFileState(t, dir)
	waitPastMtimeGranularity()
	openAndClose(t)
	after := readFileState(t, dir)
	for _, name := range []string{chunkJournalName, manifestFileName} {
		assert.Equal(t, before[name].data, after[name].data, "%s bytes", name)
		assert.True(t, before[name].mtime.Equal(after[name].mtime), "%s was written", name)
	}

	appendGarbage(t, filepath.Join(dir, chunkJournalName))
	withTail := readFileState(t, dir)
	waitPastMtimeGranularity()
	openAndClose(t)
	repaired := readFileState(t, dir)
	assert.Less(t, len(repaired[chunkJournalName].data), len(withTail[chunkJournalName].data), "the tail was cut")
}

// TestCloseRecordsATableSetItsManifestDoesNotHold pins the one write Close keeps:
// a manifest that is missing, or that names another table set, takes the
// journal's, because the journal cannot rebuild a table set the way it answers
// for a root.
func TestCloseRecordsATableSetItsManifestDoesNotHold(t *testing.T) {
	for _, tc := range []struct {
		name  string
		split func(t *testing.T, dir string, j *ChunkJournal)
	}{
		{"a manifest that is missing", func(t *testing.T, dir string, _ *ChunkJournal) {
			require.NoError(t, os.Remove(filepath.Join(dir, manifestFileName)))
		}},
		{"a manifest naming another table set", func(_ *testing.T, _ string, j *ChunkJournal) {
			j.contents.specs = append(j.contents.specs, tableSpec{name: hash.Of([]byte("rolled back")), chunkCount: 1})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			writeTestJournalingStore(t, dir, 4)
			st := openTestJournalingStoreWithLock(t, dir, JournalLockOrFail)
			c := commitTestChunk(t, st, 9)
			j := st.persister.(*ChunkJournal)
			tc.split(t, dir, j)
			specs := j.contents.specs
			require.NoError(t, st.Close())

			f, err := os.Open(filepath.Join(dir, manifestFileName))
			require.NoError(t, err)
			defer f.Close()
			onDisk, err := parseManifest(f)
			require.NoError(t, err)
			assert.True(t, equalSpecs(specs, onDisk.specs), "the manifest holds %v, want %v", onDisk.specs, specs)
			assert.Equal(t, c.Hash(), onDisk.root)
		})
	}
}

// rootlessShape is a store a process that died before its journal's first root
// record leaves, by where the manifest's root's chunk ended up.
type rootlessShape struct {
	name string
	// tableFile moves the manifest onto a table file holding the store's
	// chunks and naming no journal, as a DOLT_GC leaves it.
	tableFile bool
	// keep is how many bytes of the journal survive: all but its root record
	// when the commit's chunks reached the file, none when they died in the
	// writer's buffer.
	keep func(size int64) int64
}

var (
	rootInTableFile = rootlessShape{"the root in a table file under a manifest naming no journal", true, func(int64) int64 { return 0 }}
	rootInJournal   = rootlessShape{"the root among the journal's chunk records", false, func(size int64) int64 { return size - int64(rootHashRecordSize()) }}
	rootLost        = rootlessShape{"the root's chunk lost with the journal's buffer", false, func(int64) int64 { return 0 }}
)

// writeRootlessStore leaves the shape's store in dir and returns its manifest's
// root.
func writeRootlessStore(t *testing.T, dir string, shape rootlessShape) hash.Hash {
	t.Helper()
	ctx := context.Background()
	written := writeTestJournalingStore(t, dir, 4)

	l, _, err := newJournalLock(ctx, dir, JournalLockOrFail, lockFileTimeout)
	require.NoError(t, err)
	jm, err := newJournalManifest(ctx, dir, l)
	require.NoError(t, err)
	ok, mc, err := jm.ParseIfExists(ctx, &Stats{}, nil)
	require.NoError(t, err)
	require.True(t, ok)
	require.True(t, containsJournalSpec(mc.specs), "a new store's first commit names its journal")
	if shape.tableFile {
		data := make([][]byte, len(written))
		for i, c := range written {
			data[i] = c.Data()
		}
		src, err := persistTableData(newFSTablePersister(dir, NewUnlimitedMemQuotaProvider(), false), data...)
		require.NoError(t, err)
		next := mc
		next.specs = []tableSpec{{src.hash(), src.count()}}
		require.NoError(t, src.close())
		next.lock = generateLockHash(next.root, next.specs, next.appendix, nil)
		_, err = jm.Update(ctx, dherrors.FatalBehaviorError, mc.lock, next, &Stats{}, nil)
		require.NoError(t, err)
	}
	require.NoError(t, jm.Close())
	jp := filepath.Join(dir, chunkJournalName)
	info, err := os.Stat(jp)
	require.NoError(t, err)
	require.NoError(t, os.Truncate(jp, shape.keep(info.Size())))
	require.NoError(t, os.Remove(filepath.Join(dir, journalIndexFileName)))
	return mc.root
}

// openWarnedStore opens the store in dir under lock and collects every journal
// warning its open delivers.
func openWarnedStore(t *testing.T, dir string, lock JournalLock) (*NomsBlockStore, *[]error) {
	t.Helper()
	var warnings []error
	st, err := NewLocalJournalingStoreWithOptions(context.Background(), types.Format_DOLT.VersionString(), dir, NewUnlimitedMemQuotaProvider(), false, func(err error) { warnings = append(warnings, err) }, JournalingStoreOptions{Lock: lock})
	require.NoError(t, err)
	return st, &warnings
}

// requireOneWarning fails unless warnings holds exactly one, and it holds want.
func requireOneWarning(t *testing.T, warnings []error, want string) {
	t.Helper()
	require.Len(t, warnings, 1, "%v", warnings)
	assert.Contains(t, warnings[0].Error(), want)
}

// TestRootlessJournalKeepsAManifestRootTheStoreHolds pins the open of a journal
// holding no root record under a manifest whose root's chunk the store holds:
// a DOLT_GC's table file, or a commit cut after its chunks reached the journal.
// Every open serves that root and its chunk reads back; a writable open records
// it in the journal, so the next open has nothing to report.
func TestRootlessJournalKeepsAManifestRootTheStoreHolds(t *testing.T) {
	ctx := context.Background()
	const want = "the store opens at its manifest's root"
	for _, shape := range []rootlessShape{rootInTableFile, rootInJournal} {
		t.Run(shape.name, func(t *testing.T) {
			t.Run("a writable open serves the root, warns, and records it", func(t *testing.T) {
				dir := t.TempDir()
				root := writeRootlessStore(t, dir, shape)

				st, warnings := openWarnedStore(t, dir, JournalLockOrFail)
				requireRoot(t, st, root)
				got, err := st.Get(ctx, root)
				require.NoError(t, err)
				assert.False(t, got.IsEmpty(), "the root's chunk reads back")
				requireOneWarning(t, *warnings, want)
				require.NoError(t, st.Close())

				st, warnings = openWarnedStore(t, dir, JournalLockOrFail)
				requireRoot(t, st, root)
				assert.Empty(t, *warnings, "the journal recorded the root")
				c := commitTestChunk(t, st, 9)
				require.NoError(t, st.Close())

				st, _ = openWarnedStore(t, dir, JournalLockOrFail)
				defer func() { require.NoError(t, st.Close()) }()
				requireRoot(t, st, c.Hash())
			})

			t.Run("a read-only open serves the root and reports nothing", func(t *testing.T) {
				dir := t.TempDir()
				root := writeRootlessStore(t, dir, shape)

				st, warnings := openWarnedStore(t, dir, JournalReadOnly)
				defer func() { require.NoError(t, st.Close()) }()
				requireRoot(t, st, root)
				got, err := st.Get(ctx, root)
				require.NoError(t, err)
				assert.False(t, got.IsEmpty())
				assert.Empty(t, *warnings)
			})
		})
	}
}

// TestRootlessJournalOpensEmptyWhenItsManifestRootIsLost pins the open of a new
// store whose first commit died after Update wrote the manifest and before the
// journal wrote that commit's buffered chunks out: the manifest's root names a
// chunk the store does not hold, so every open serves the empty root, and the
// store takes a commit that survives a reopen.
func TestRootlessJournalOpensEmptyWhenItsManifestRootIsLost(t *testing.T) {
	ctx := context.Background()
	const want = "so the store opens at the empty root"

	t.Run("a writable open serves the empty root, warns, and takes a commit", func(t *testing.T) {
		dir := t.TempDir()
		lost := writeRootlessStore(t, dir, rootLost)

		st, warnings := openWarnedStore(t, dir, JournalLockOrFail)
		requireRoot(t, st, hash.Hash{})
		requireOneWarning(t, *warnings, want)
		assert.Contains(t, (*warnings)[0].Error(), lost.String())
		require.NoError(t, st.Close())

		st, warnings = openWarnedStore(t, dir, JournalLockOrFail)
		requireRoot(t, st, hash.Hash{})
		requireOneWarning(t, *warnings, want)
		c := commitTestChunk(t, st, 9)
		require.NoError(t, st.Close())

		st, warnings = openWarnedStore(t, dir, JournalLockOrFail)
		defer func() { require.NoError(t, st.Close()) }()
		requireRoot(t, st, c.Hash())
		assert.Empty(t, *warnings, "a journal holding a root reports nothing")
	})

	t.Run("a read-only open before any writable one serves the empty root and reports nothing", func(t *testing.T) {
		dir := t.TempDir()
		lost := writeRootlessStore(t, dir, rootLost)

		st, warnings := openWarnedStore(t, dir, JournalReadOnly)
		defer func() { require.NoError(t, st.Close()) }()
		requireRoot(t, st, hash.Hash{})
		has, err := st.Has(ctx, lost)
		require.NoError(t, err)
		assert.False(t, has)
		assert.Empty(t, *warnings)
	})
}
