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

package v1

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/slackhq/spark-gateway/internal/domain"
	"github.com/slackhq/spark-gateway/internal/gateway/repository"
	"github.com/stretchr/testify/assert"
)

func TestClusterHandlerList(t *testing.T) {
	clusterRepo := &repository.ClusterRepositoryMock{
		GetAllFunc: func() []domain.KubeCluster {
			return []domain.KubeCluster{
				{
					Name: "clusterB", ClusterId: "b", MasterURL: "https://b", RoutingWeight: 1,
					CertificateAuthorityB64File: "/secret/ca",
					Namespaces:                  []domain.KubeNamespace{{Name: "ns1", NamespaceId: "n1", RoutingWeight: 2}},
				},
				{Name: "clusterA", ClusterId: "a", MasterURL: "https://a"},
			}
		},
	}

	router, v1Group := NewV1Router()
	RegisterClusterRoutes(v1Group, clusterRepo)

	w := httptest.NewRecorder()
	req, _ := http.NewRequest(http.MethodGet, "/api/v1/clusters", nil)
	router.ServeHTTP(w, req)

	assert.Equal(t, http.StatusOK, w.Code)
	assert.NotContains(t, w.Body.String(), "/secret/ca", "CA file path must not be exposed")

	var got []ClusterSummary
	assert.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
	assert.Equal(t, []ClusterSummary{
		{Name: "clusterA", Id: "a", MasterURL: "https://a", Namespaces: []NamespaceSummary{}},
		{Name: "clusterB", Id: "b", MasterURL: "https://b", RoutingWeight: 1, Namespaces: []NamespaceSummary{{Name: "ns1", Id: "n1", RoutingWeight: 2}}},
	}, got)
}
