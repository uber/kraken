// Copyright (c) 2016-2026 Uber Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package auth

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
)

// authorize sends a token request to realm through a new token handler.
func authorize(t *testing.T, realm string) error {
	t.Helper()
	h := NewTokenHandlerWithOptions(TokenHandlerOptions{
		Scopes: []Scope{RepositoryScope{Repository: "foo/bar", Actions: []string{"pull"}}},
	})
	req := mustNewRequest(t, http.MethodGet, "http://registry.test/v2/")
	return h.AuthorizeRequest(req, map[string]string{"realm": realm, "service": "test"})
}

func TestTokenRequestRedirect(t *testing.T) {
	token := func(w http.ResponseWriter, _ *http.Request) {
		_, err := w.Write([]byte(`{"token":"t"}`))
		require.NoError(t, err)
	}
	other := httptest.NewServer(http.HandlerFunc(token))
	defer other.Close()

	mux := http.NewServeMux()
	mux.HandleFunc("/token", token)
	mux.Handle("/same", http.RedirectHandler("/token", http.StatusFound))
	mux.Handle("/other", http.RedirectHandler(other.URL+"/token", http.StatusFound))
	realm := httptest.NewServer(mux)
	defer realm.Close()

	require.NoError(t, authorize(t, realm.URL+"/same"))

	err := authorize(t, realm.URL+"/other")
	require.ErrorContains(t, err, "refusing authentication redirect")
}

func TestTokenRequestErrorHasStatus(t *testing.T) {
	realm := httptest.NewServer(http.NotFoundHandler())
	defer realm.Close()

	err := authorize(t, realm.URL+"/token")
	require.ErrorContains(t, err, "404 Not Found")
}
