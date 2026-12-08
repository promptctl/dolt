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

// openTestJournalingStoreReporting opens the store at |dir| and returns it with
// the journal warnings its open reports.
func openTestJournalingStoreReporting(t *testing.T, dir string, lock JournalLock) (*NomsBlockStore, *[]error) {
	t.Helper()
	var warnings []error
	st, err := NewLocalJournalingStoreWithOptions(context.Background(), types.Format_DOLT.VersionString(), dir, NewUnlimitedMemQuotaProvider(), false, func(err error) { warnings = append(warnings, err) }, JournalingStoreOptions{Lock: lock})
	require.NoError(t, err)
	return st, &warnings
}

// copyStoreDir copies the store files in |dir| to a new directory: the files a
// process killed at this instant leaves, without the records its writer still
// buffers.
func copyStoreDir(t *testing.T, dir string) string {
	t.Helper()
	dst := t.TempDir()
	for name, f := range readFileState(t, dir) {
		require.NoError(t, os.WriteFile(filepath.Join(dst, name), f.data, 0o644))
	}
	return dst
}

// requireHolds fails unless |st| serves |root| and reads back every chunk in |want|.
func requireHolds(t *testing.T, st *NomsBlockStore, root hash.Hash, want ...chunks.Chunk) {
	t.Helper()
	requireRoot(t, st, root)
	for _, c := range want {
		got, err := st.Get(context.Background(), c.Hash())
		require.NoError(t, err)
		assert.Equal(t, c.Data(), got.Data(), "chunk %s", c.Hash())
	}
}

// TestAFirstCommitKilledAtAnyStepOpensAtARootTheStoreHolds stops a new store's
// first commit after each of its durable writes: the chunk records, the
// manifest naming their root, the root record. The files a kill leaves at each
// step open at a root the store holds, and so does a read-only open that meets
// the live writer at that step.
func TestAFirstCommitKilledAtAnyStepOpensAtARootTheStoreHolds(t *testing.T) {
	ctx := context.Background()
	j := makeTestChunkJournal(t)
	dir := j.backing.dir
	child := chunks.NewChunk([]byte("a chunk the root reaches"))
	root := chunks.NewChunk([]byte("the first commit's root"))
	mt := newMemTable(1 << 10)
	for _, c := range []chunks.Chunk{child, root} {
		require.Equal(t, chunkAdded, mt.addChunk(c.Hash(), c.Data()))
	}

	for _, step := range []struct {
		name     string
		write    func(t *testing.T)
		root     hash.Hash
		holds    []chunks.Chunk
		warnings int
	}{
		{"the chunk records", func(t *testing.T) {
			_, _, err := j.Persist(ctx, dherrors.FatalBehaviorError, mt, emptyChunkSource{}, nil, &Stats{})
			require.NoError(t, err)
		}, hash.Hash{}, nil, 0},
		{"the manifest naming their root", func(t *testing.T) {
			next := manifestContents{nbfVers: j.contents.nbfVers, root: root.Hash(), specs: []tableSpec{{name: journalAddr, chunkCount: j.wr.recordCount()}}}
			next.lock = generateLockHash(next.root, next.specs, nil, nil)
			require.NoError(t, j.flushToBackingManifest(ctx, dherrors.FatalBehaviorError, next, &Stats{}))
		}, root.Hash(), []chunks.Chunk{root, child}, 1},
		{"the root record", func(t *testing.T) {
			require.NoError(t, j.wr.commitRootHash(ctx, dherrors.FatalBehaviorError, root.Hash()))
		}, root.Hash(), []chunks.Chunk{root, child}, 0},
	} {
		t.Run("killed after "+step.name, func(t *testing.T) {
			step.write(t)
			killed := copyStoreDir(t, dir)

			st, warnings := openTestJournalingStoreReporting(t, killed, JournalLockOrFail)
			requireHolds(t, st, step.root, step.holds...)
			require.NoError(t, st.Close())
			assert.Len(t, *warnings, step.warnings, "the open after the kill reports %v", *warnings)

			st, warnings = openTestJournalingStoreReporting(t, killed, JournalLockOrFail)
			requireHolds(t, st, step.root, step.holds...)
			require.NoError(t, st.Close())
			assert.Empty(t, *warnings, "the open after the first records the root it served")

			st, warnings = openTestJournalingStoreReporting(t, dir, JournalReadOnly)
			requireHolds(t, st, step.root, step.holds...)
			require.NoError(t, st.Close())
			assert.Empty(t, *warnings, "a read-only open meeting the live writer reports nothing")
		})
	}
}

// TestATableSetCommitKilledAfterItsManifestOpensAtTheRootBefore stops, after
// its manifest write, a commit that changes the table set of a store whose
// journal holds root records. The journal answers for the store's root, so the
// files a kill leaves open at the root before the commit, which the store holds.
func TestATableSetCommitKilledAfterItsManifestOpensAtTheRootBefore(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	written := writeTestJournalingStore(t, dir, 4)
	before := written[len(written)-1]
	st := openTestJournalingStoreWithLock(t, dir, JournalLockOrFail)
	defer func() { require.NoError(t, st.Close()) }()
	requireRoot(t, st, before.Hash())
	j := st.persister.(*ChunkJournal)

	named := chunks.NewChunk([]byte("the root the killed commit names"))
	mt := newMemTable(1 << 10)
	require.Equal(t, chunkAdded, mt.addChunk(named.Hash(), named.Data()))
	_, _, err := j.Persist(ctx, dherrors.FatalBehaviorError, mt, emptyChunkSource{}, nil, &Stats{})
	require.NoError(t, err)
	next := j.contents
	next.root = named.Hash()
	next.lock = generateLockHash(next.root, next.specs, next.appendix, nil)
	require.NoError(t, j.flushToBackingManifest(ctx, dherrors.FatalBehaviorError, next, &Stats{}))
	killed := copyStoreDir(t, dir)

	reopened, warnings := openTestJournalingStoreReporting(t, killed, JournalLockOrFail)
	defer func() { require.NoError(t, reopened.Close()) }()
	requireHolds(t, reopened, before.Hash(), written...)
	assert.Empty(t, *warnings)
}

// writeStoreWithNoRootRecord leaves in |dir| a store whose journal holds no record under
// a manifest naming |specs| (of the manifest a store of four commits wrote) and
// that store's root, which only the journal held. It returns the root.
func writeStoreWithNoRootRecord(t *testing.T, dir string, specs func(mc manifestContents) []tableSpec) hash.Hash {
	t.Helper()
	ctx := context.Background()
	writeTestJournalingStore(t, dir, 4)
	l, _, err := newJournalLock(ctx, dir, JournalLockOrFail, lockFileTimeout)
	require.NoError(t, err)
	jm, err := newJournalManifest(ctx, dir, l)
	require.NoError(t, err)
	ok, mc, err := jm.ParseIfExists(ctx, &Stats{}, nil)
	require.NoError(t, err)
	require.True(t, ok)
	next := mc
	next.specs = specs(mc)
	next.lock = generateLockHash(next.root, next.specs, next.appendix, nil)
	_, err = jm.Update(ctx, dherrors.FatalBehaviorError, mc.lock, next, &Stats{}, nil)
	require.NoError(t, err)
	require.NoError(t, jm.Close())
	require.NoError(t, os.Truncate(filepath.Join(dir, chunkJournalName), 0))
	require.NoError(t, os.Remove(filepath.Join(dir, journalIndexFileName)))
	return mc.root
}

// requireRefused fails unless opening the store at |dir| with |lock| refuses its
// manifest's root |root|, naming the journal and the root, and leaves the
// journal and the manifest as they were.
func requireRefused(t *testing.T, dir string, lock JournalLock, root hash.Hash) {
	t.Helper()
	before := readFileState(t, dir)
	st, warnings := openTestJournalingStoreReporting(t, dir, lock)
	_, err := st.Root(context.Background())
	require.ErrorIs(t, err, ErrManifestRootNotHeld)
	assert.ErrorContains(t, err, filepath.Join(dir, chunkJournalName))
	assert.ErrorContains(t, err, root.String())
	require.NoError(t, st.Close())
	assert.Empty(t, *warnings)
	after := readFileState(t, dir)
	for _, name := range []string{chunkJournalName, manifestFileName} {
		assert.Equal(t, before[name].data, after[name].data, "%s bytes", name)
	}
	_, had := before[chunkJournalName]
	_, has := after[chunkJournalName]
	assert.Equal(t, had, has, "the open left the journal file as it found it")
}

// TestAManifestRootAJournalItNamesDoesNotHoldIsRefused pins the open of a store
// whose manifest names the journal and a root the store holds no chunk for: the
// journal lost its records (truncated, or the file gone). Dolt's own writes never
// leave it, so every open refuses it by name and writes neither file.
func TestAManifestRootAJournalItNamesDoesNotHoldIsRefused(t *testing.T) {
	for _, tc := range []struct {
		name string
		lock JournalLock
	}{
		{"a writable open of a journal holding no record", JournalLockOrFail},
		{"a read-only open of a journal holding no record", JournalReadOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			root := writeStoreWithNoRootRecord(t, dir, func(mc manifestContents) []tableSpec { return mc.specs })
			requireRefused(t, dir, tc.lock, root)
		})
	}
	for _, tc := range []struct {
		name string
		lock JournalLock
	}{
		{"a writable open of no journal file", JournalLockOrFail},
		{"a read-only open of no journal file", JournalReadOnly},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			written := writeTestJournalingStore(t, dir, 4)
			require.NoError(t, os.Remove(filepath.Join(dir, chunkJournalName)))
			require.NoError(t, os.Remove(filepath.Join(dir, journalIndexFileName)))
			requireRefused(t, dir, tc.lock, written[len(written)-1].Hash())
		})
	}
}

// TestAJournalWithNoRootRecordServesARootItsManifestKeepsElsewhere pins the open of a
// journal holding no root record under a manifest that does not name the
// journal, the shape a process that died after a DOLT_GC leaves: the root is in
// table files, of this generation or an older one, which the journal does not
// see. The store opens at that root, a writable open records it and reports
// once, and a commit lands on it.
func TestAJournalWithNoRootRecordServesARootItsManifestKeepsElsewhere(t *testing.T) {
	dir := t.TempDir()
	root := writeStoreWithNoRootRecord(t, dir, func(manifestContents) []tableSpec { return nil })

	st, warnings := openTestJournalingStoreReporting(t, dir, JournalReadOnly)
	requireRoot(t, st, root)
	require.NoError(t, st.Close())
	assert.Empty(t, *warnings, "a read-only open reports nothing")

	st, warnings = openTestJournalingStoreReporting(t, dir, JournalLockOrFail)
	requireRoot(t, st, root)
	c := commitTestChunk(t, st, 9)
	require.NoError(t, st.Close())
	require.Len(t, *warnings, 1)
	assert.ErrorContains(t, (*warnings)[0], "holds no root record: the store opens at its manifest's root "+root.String())

	st, warnings = openTestJournalingStoreReporting(t, dir, JournalLockOrFail)
	defer func() { require.NoError(t, st.Close()) }()
	requireRoot(t, st, c.Hash())
	assert.Empty(t, *warnings, "the journal answers for its root")
}

// TestAJournalWithNoRootRecordPastAnIndexBatchReopensClean pins that a writable open of
// a journal holding more chunk records than an index batch, and no root record,
// writes no index batch: a batch ends at a root record, and the next open
// would reject one that does not.
func TestAJournalWithNoRootRecordPastAnIndexBatchReopensClean(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	l, _, err := newJournalLock(ctx, dir, JournalLockOrFail, lockFileTimeout)
	require.NoError(t, err)
	m, err := newJournalManifest(ctx, dir, l)
	require.NoError(t, err)
	p := newFSTablePersister(dir, NewUnlimitedMemQuotaProvider(), false)
	j, err := newChunkJournal(ctx, types.Format_DOLT.VersionString(), dir, m, p.(*fsTablePersister), dherrors.FatalBehaviorError, nil)
	require.NoError(t, err)
	mt, _ := randomMemTable(journalIndexDefaultMaxNovel + 1)
	_, _, err = j.Persist(ctx, dherrors.FatalBehaviorError, mt, emptyChunkSource{}, nil, &Stats{})
	require.NoError(t, err)
	require.NoError(t, j.Close())
	require.NoError(t, m.Close())

	for _, open := range []string{"first", "second"} {
		st, warnings := openTestJournalingStoreReporting(t, dir, JournalLockOrFail)
		requireRoot(t, st, hash.Hash{})
		require.NoError(t, st.Close())
		assert.Empty(t, *warnings, "the %s open reports %v", open, *warnings)
	}
}
