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

// Package ui serves the web UI built from /frontend. `npm run build` in /frontend
// writes its output into ./dist, which is embedded into the gateway binary.
package ui

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"

	"github.com/gin-gonic/gin"
)

const BasePath = "/ui"

//go:embed all:dist
var distFS embed.FS

const notBuiltMessage = "Spark Gateway UI has not been built. Run `npm ci && npm run build` in ./frontend and rebuild the gateway."

// RegisterUIRoutes serves the single page app under BasePath. Static assets are served
// directly; any other path falls back to index.html so client side routing works.
func RegisterUIRoutes(router *gin.Engine) {
	dist, _ := fs.Sub(distFS, "dist")
	registerUIRoutes(router, dist)
}

func registerUIRoutes(router *gin.Engine, dist fs.FS) {
	fileServer := http.StripPrefix(BasePath, http.FileServer(http.FS(dist)))

	router.GET("/", func(c *gin.Context) {
		c.Redirect(http.StatusFound, BasePath+"/")
	})
	router.GET(BasePath+"/*filepath", func(c *gin.Context) {
		file := strings.TrimPrefix(path.Clean(c.Param("filepath")), "/")

		if file != "" && file != "index.html" {
			if stat, err := fs.Stat(dist, file); err == nil && !stat.IsDir() {
				// Vite fingerprints everything under assets/, so it is safe to cache forever.
				if strings.HasPrefix(file, "assets/") {
					c.Header("Cache-Control", "public, max-age=31536000, immutable")
				}
				fileServer.ServeHTTP(c.Writer, c.Request)
				return
			}
		}

		index, err := fs.ReadFile(dist, "index.html")
		if err != nil {
			c.String(http.StatusNotFound, notBuiltMessage)
			return
		}
		c.Header("Cache-Control", "no-cache")
		c.Data(http.StatusOK, "text/html; charset=utf-8", index)
	})
}
