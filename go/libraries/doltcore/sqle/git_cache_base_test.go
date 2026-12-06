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

package sqle

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestGitRemoteDialerCarriesTheCacheBaseNamedForItsRoot(t *testing.T) {
	p := &DoltDatabaseProvider{}
	p.SetGitCacheBaseFor(func(root string) string { return "/short/" + root })

	d := p.gitRemoteDialer(nil, "db")
	root, ok := d.GitCacheRoot()
	require.True(t, ok)
	require.Equal(t, "db", root)
	base, ok := d.GitCacheBase()
	require.True(t, ok)
	require.Equal(t, "/short/db", base)
}

func TestGitRemoteDialerWithoutACacheBaseKeepsTheCacheUnderTheRoot(t *testing.T) {
	d := (&DoltDatabaseProvider{}).gitRemoteDialer(nil, "db")
	_, ok := d.GitCacheBase()
	require.False(t, ok)
}
