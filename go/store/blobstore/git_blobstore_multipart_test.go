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

package blobstore

import (
	"bytes"
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"

	git "github.com/dolthub/dolt/go/store/blobstore/internal/git"
)

type trackingReadCloser struct {
	io.Reader
	closed bool
}

func (t *trackingReadCloser) Close() error {
	t.closed = true
	return nil
}

func TestMultiPartReadCloser_ReadConcatenatesAcrossPartsWithOffsets(t *testing.T) {
	ctx := context.Background()

	oid1 := "0123456789abcdef0123456789abcdef01234567"
	oid2 := "89abcdef0123456789abcdef0123456789abcdef"

	blobs := map[string][]byte{
		oid1: []byte("hello"),
		oid2: []byte("world!"),
	}

	api := fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			b, ok := blobs[oid.String()]
			require.True(t, ok, "unexpected oid %s", oid.String())
			return io.NopCloser(bytes.NewReader(b)), nil
		},
	}

	rc := &multiPartReadCloser{
		ctx:  ctx,
		open: streamSlice(api),
		slices: []chunkPartSlice{
			{oidHex: oid1, offset: 1, length: 3}, // "ell"
			{oidHex: oid2, offset: 2, length: 3}, // "rld"
		},
	}
	defer func() { _ = rc.Close() }()

	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, []byte("ellrld"), got)
}

func TestMultiPartReadCloser_ReadUnexpectedEOFWhenPartShorterThanDeclared(t *testing.T) {
	ctx := context.Background()

	oid := "0123456789abcdef0123456789abcdef01234567"
	api := fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader([]byte("hi"))), nil // 2 bytes
		},
	}

	rc := &multiPartReadCloser{
		ctx:  ctx,
		open: streamSlice(api),
		slices: []chunkPartSlice{
			{oidHex: oid, offset: 0, length: 3}, // expect 3 bytes, only 2 available
		},
	}
	defer func() { _ = rc.Close() }()

	_, err := io.ReadAll(rc)
	require.Error(t, err)
	require.True(t, errors.Is(err, io.ErrUnexpectedEOF))
}

func TestMultiPartReadCloser_CloseClosesUnderlyingPartReader(t *testing.T) {
	ctx := context.Background()

	oid := "0123456789abcdef0123456789abcdef01234567"
	underlying := &trackingReadCloser{Reader: bytes.NewReader([]byte("hello"))}

	api := fakeGitAPI{
		blobReader: func(ctx context.Context, oid git.OID) (io.ReadCloser, error) {
			return underlying, nil
		},
	}

	rc := &multiPartReadCloser{
		ctx:  ctx,
		open: streamSlice(api),
		slices: []chunkPartSlice{
			{oidHex: oid, offset: 0, length: 1},
		},
	}

	// Force the underlying reader to be opened.
	buf := make([]byte, 1)
	_, err := rc.Read(buf)
	require.NoError(t, err)

	require.NoError(t, rc.Close())
	require.True(t, underlying.closed)
}

// onceEmptyReader answers one read with (0, nil), as a reader may for an
// empty buffer, and fails any read after it that asks for nothing.
type onceEmptyReader struct {
	data  []byte
	asked bool
}

func (r *onceEmptyReader) Read(p []byte) (int, error) {
	if len(p) == 0 {
		if r.asked {
			return 0, errors.New("asked again for nothing after answering (0, nil)")
		}
		r.asked = true
		return 0, nil
	}
	n := copy(p, r.data)
	r.data = r.data[n:]
	if len(r.data) == 0 {
		return n, io.EOF
	}
	return n, nil
}

// A read into an empty buffer answers (0, nil) once, as the part's reader
// did, rather than asking the part again until it gives bytes it cannot.
func TestMultiPartReadCloser_AnEmptyReadReturns(t *testing.T) {
	part := &onceEmptyReader{data: []byte("bytes")}
	rc := &multiPartReadCloser{
		ctx:    context.Background(),
		open:   func(context.Context, chunkPartSlice) (io.ReadCloser, error) { return io.NopCloser(part), nil },
		slices: []chunkPartSlice{{oidHex: "part", length: 5}},
	}
	n, err := rc.Read(nil)
	require.NoError(t, err)
	require.Zero(t, n)
	got, err := io.ReadAll(rc)
	require.NoError(t, err)
	require.Equal(t, "bytes", string(got))
}
