// Copyright (c) 2025, Salesforce, Inc.
// SPDX-License-Identifier: Apache-2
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

package ui

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/fstest"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
)

func init() {
	gin.SetMode(gin.TestMode)
}

func serve(t *testing.T, dist fstest.MapFS, path string) *httptest.ResponseRecorder {
	t.Helper()
	router := gin.New()
	registerUIRoutes(router, dist)
	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, path, nil)
	router.ServeHTTP(w, req)
	return w
}

func TestUIRoutes(t *testing.T) {
	dist := fstest.MapFS{
		"index.html":      {Data: []byte("<html>index</html>")},
		"favicon.svg":     {Data: []byte("<svg/>")},
		"assets/app-1.js": {Data: []byte("console.log(1)")},
	}

	tests := []struct {
		name, path, body, cacheControl string
		code                           int
	}{
		{name: "root redirects", path: "/", code: http.StatusFound},
		{name: "base path redirects", path: "/ui", code: http.StatusMovedPermanently},
		{name: "index", path: "/ui/", code: http.StatusOK, body: "<html>index</html>", cacheControl: "no-cache"},
		{name: "spa fallback", path: "/ui/applications/abc", code: http.StatusOK, body: "<html>index</html>", cacheControl: "no-cache"},
		{name: "static file", path: "/ui/favicon.svg", code: http.StatusOK, body: "<svg/>"},
		{name: "hashed asset", path: "/ui/assets/app-1.js", code: http.StatusOK, body: "console.log(1)", cacheControl: "public, max-age=31536000, immutable"},
		{name: "traversal falls back to index", path: "/ui/../../etc/passwd", code: http.StatusOK, body: "<html>index</html>"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := serve(t, dist, tt.path)
			assert.Equal(t, tt.code, w.Code)
			if tt.body != "" {
				assert.Equal(t, tt.body, w.Body.String())
			}
			if tt.cacheControl != "" {
				assert.Equal(t, tt.cacheControl, w.Header().Get("Cache-Control"))
			}
		})
	}
}

func TestUINotBuilt(t *testing.T) {
	w := serve(t, fstest.MapFS{}, "/ui/")
	assert.Equal(t, http.StatusNotFound, w.Code)
	assert.Contains(t, w.Body.String(), "has not been built")
}
