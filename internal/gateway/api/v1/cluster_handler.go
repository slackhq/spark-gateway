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
	"net/http"
	"sort"

	"github.com/gin-gonic/gin"
	"github.com/slackhq/spark-gateway/internal/domain"
	"github.com/slackhq/spark-gateway/internal/gateway/repository"
)

// NamespaceSummary is the public view of a configured namespace.
type NamespaceSummary struct {
	Name          string  `json:"name"`
	Id            string  `json:"id"`
	RoutingWeight float64 `json:"routingWeight"`
}

// ClusterSummary is the public view of a configured cluster. It intentionally omits
// connection details such as the certificate authority file.
type ClusterSummary struct {
	Name          string             `json:"name"`
	Id            string             `json:"id"`
	MasterURL     string             `json:"masterURL"`
	RoutingWeight float64            `json:"routingWeight"`
	Namespaces    []NamespaceSummary `json:"namespaces"`
}

func NewClusterSummary(c domain.KubeCluster) ClusterSummary {
	namespaces := make([]NamespaceSummary, 0, len(c.Namespaces))
	for _, ns := range c.Namespaces {
		namespaces = append(namespaces, NamespaceSummary{Name: ns.Name, Id: ns.NamespaceId, RoutingWeight: ns.RoutingWeight})
	}

	return ClusterSummary{
		Name:          c.Name,
		Id:            c.ClusterId,
		MasterURL:     c.MasterURL,
		RoutingWeight: c.RoutingWeight,
		Namespaces:    namespaces,
	}
}

type ClusterHandler struct {
	clusterRepo repository.ClusterRepository
}

func NewClusterHandler(clusterRepo repository.ClusterRepository) *ClusterHandler {
	return &ClusterHandler{clusterRepo: clusterRepo}
}

// List godoc
// @Summary List configured clusters
// @Description Lists the Kubernetes clusters and namespaces configured in Spark Gateway.
// @Tags Clusters
// @Accept json
// @Produce json
// @Security BasicAuth
// @Success 200 {array} v1.ClusterSummary "List of ClusterSummary objects"
// @Router /v1/clusters [get]
func (h *ClusterHandler) List(c *gin.Context) {
	clusters := h.clusterRepo.GetAll()

	summaries := make([]ClusterSummary, 0, len(clusters))
	for _, cluster := range clusters {
		summaries = append(summaries, NewClusterSummary(cluster))
	}
	sort.Slice(summaries, func(i, j int) bool { return summaries[i].Name < summaries[j].Name })

	c.JSON(http.StatusOK, summaries)
}
