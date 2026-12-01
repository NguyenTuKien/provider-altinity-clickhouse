// Copyright (C) 2026 The OpenEverest Contributors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package components contains custom spec types for provider component types.
//
// Each struct here corresponds to a component type defined in versions.yaml
// and is converted to an OpenAPI schema during generation.
// Add fields when a component type needs custom configuration beyond
// what the base Instance spec provides.
//
// +k8s:openapi-gen=true
package components

// ClickHouseParameters defines custom parameters for the ClickHouse engine component.
// Provider users specify these fields in the Instance's engine component parameters.
type ClickHouseParameters struct {
	// Configuration holds custom ClickHouse server settings as YAML.
	// Each entry maps to a server-level setting rendered into config.d,
	// e.g. `max_concurrent_queries: 200` or `logger/level: information`.
	Configuration string `json:"configuration,omitempty"`

	// PodMonitor gates creation of a Prometheus PodMonitor for the ClickHouse
	// pods. The native metrics endpoint is always exposed; this only controls
	// whether the operator manages a PodMonitor. One of "enabled" or "disabled".
	PodMonitor string `json:"podMonitor,omitempty"`

	// TLS configures encrypted connections. When enabled, the provider uses
	// cert-manager to issue a server certificate, serves HTTPS (8443) and the
	// secure native protocol (9440), and runs distributed queries between
	// replicas over TLS. See TLSParameters.Mode for the plaintext ports.
	TLS *TLSParameters `json:"tls,omitempty"`

	// StorageReclaimPolicy controls what happens to the data volumes (ClickHouse
	// and, in the replicated topology, Keeper) when the Instance is deleted or a
	// replica is removed. One of "Retain" (default) or "Delete". Retained volumes
	// are re-attached when an Instance with the same name is created in the same
	// namespace.
	StorageReclaimPolicy string `json:"storageReclaimPolicy,omitempty"`
	// QueryLimits caps the memory and time queries may use, so a heavy query
	// fails with MEMORY_LIMIT_EXCEEDED or TIMEOUT_EXCEEDED instead of the pod
	// being OOM-killed. Applied with defaults when omitted.
	QueryLimits *QueryLimitsParameters `json:"queryLimits,omitempty"`
	// TieredStorage adds a storage policy "tiered" whose volumes are these
	// tiers, in order: first "default", the data volume and the disks it adds
	// (added when not set), then each on volumes of its own, e.g. HDD after
	// SSD, or on S3. Tables opt in with
	// `SETTINGS storage_policy = 'tiered'` and move data down with
	// `TTL ... TO VOLUME '<name>'`; the default policy is unchanged. Tiers can
	// be added, also between existing ones, but not removed, reordered or
	// changed between volume and S3: tables with parts on them would no longer
	// load.
	TieredStorage []StorageTierParameters `json:"tieredStorage,omitempty"`
	// LoadBalancerSourceRanges limits a LoadBalancer exposure to these client
	// addresses: comma-separated CIDRs such as "203.0.113.0/24,198.51.100.7/32",
	// so the Instance form can edit them; empty lets anyone in. The platform
	// offers the LoadBalancer exposure only where it has a load balancer.
	LoadBalancerSourceRanges string `json:"loadBalancerSourceRanges,omitempty"`
	// ExternalPorts chooses the ports an Instance exposed through a NodePort or
	// LoadBalancer opens outside the cluster: "all" (default), or "tls", only the
	// secure ports (HTTPS 8443, native TLS 9440). With "tls" the client Service
	// stays in the cluster with every port, and a <name>-public Service carries
	// the exposure. Needs TLS enabled.
	ExternalPorts string `json:"externalPorts,omitempty"`
}

// QueryLimitsParameters configures the server memory budget and the settings
// profiles: "default" (the application user and SQL-created users without a
// profile) and "readonly" (for BI users: `CREATE USER bi ... SETTINGS PROFILE 'readonly'`).
type QueryLimitsParameters struct {
	// ServerMemoryPercent is the share of the engine's memory limit all queries
	// together may use (max_server_memory_usage), from 10 to 95. Default 80;
	// the rest is left to memory ClickHouse does not track.
	ServerMemoryPercent int `json:"serverMemoryPercent,omitempty"`
	// MaxMemoryUsage caps the memory of one query (max_memory_usage), as a
	// Kubernetes quantity such as "2Gi". Default half the engine's memory
	// limit; must not exceed the server memory budget.
	MaxMemoryUsage string `json:"maxMemoryUsage,omitempty"`
	// MaxExecutionTime cancels queries of the default profile running longer
	// than this many seconds (max_execution_time). Default 0, no limit, so
	// long ETL and INSERT ... SELECT keep working.
	MaxExecutionTime int `json:"maxExecutionTime,omitempty"`
	// ReadonlyMaxExecutionTime is max_execution_time of the readonly profile,
	// in seconds. Default 300.
	ReadonlyMaxExecutionTime int `json:"readonlyMaxExecutionTime,omitempty"`
	// SpillToDisk lets GROUP BY and ORDER BY write to disk once they use half
	// of MaxMemoryUsage instead of failing. One of "enabled" (default) or "disabled".
	SpillToDisk string `json:"spillToDisk,omitempty"`
}

// StorageTierParameters is one volume of the "tiered" storage policy: set
// size or disks for volumes of its own, or storageRef or storageRefs for S3.
type StorageTierParameters struct {
	// Name is the volume name in the policy, used by TTL ... TO VOLUME:
	// lowercase letters and digits, starting with a letter, at most 16
	// characters. "default" is only the first tier: the data volume
	// (spec.components[engine].storage) plus its disks.
	Name string `json:"name"`
	// Size of the tier's volume on each replica, as a Kubernetes quantity
	// such as "500Gi": a tier on one volume. Use disks for several.
	Size string `json:"size,omitempty"`
	// StorageClass of the volume set by size; the cluster default when empty.
	StorageClass string `json:"storageClass,omitempty"`
	// Disks puts the tier on several volumes per replica, which share its
	// parts: each on storage with IOPS of its own, e.g. another StorageClass.
	// Disks can be added at the end, not removed.
	Disks []TierDiskParameters `json:"disks,omitempty"`
	// StorageRef names a BackupStorage in the Instance's namespace whose S3
	// bucket holds the tier, under <namespace>/<instance>/<name>/.
	StorageRef string `json:"storageRef,omitempty"`
	// StorageRefs puts the tier on several BackupStorages, which share its
	// parts; the first holds it under <namespace>/<instance>/<name>/, the next
	// ones under <name>_1/, <name>_2/... They can be added at the end, not
	// removed or changed.
	StorageRefs []string `json:"storageRefs,omitempty"`
	// CachePercent is the share of the engine's storage size used as a local
	// read cache for an S3 tier, from 1 to 50, split between its
	// BackupStorages. Default 10. The caches of all S3 tiers together take at
	// most 50.
	CachePercent int `json:"cachePercent,omitempty"`
	// LoadBalancing chooses the disk of the tier a new part goes to:
	// "round_robin" (default) in turn, or "least_used" the one with the most
	// free space, for disks of different sizes.
	LoadBalancing string `json:"loadBalancing,omitempty"`
}

// TierDiskParameters is one volume of a tier.
type TierDiskParameters struct {
	// Size of the volume on each replica, as a Kubernetes quantity such as "500Gi".
	Size string `json:"size"`
	// StorageClass of the volume; the cluster default when empty.
	StorageClass string `json:"storageClass,omitempty"`
}

// TLSParameters configures TLS for client connections to ClickHouse.
type TLSParameters struct {
	// Enabled turns on TLS. One of "enabled" or "disabled" (default). Requires
	// cert-manager to be installed in the cluster.
	Enabled string `json:"enabled,omitempty"`

	// Mode is "required" (default) or "optional". Required exposes only the
	// secure ports to clients and restricts the plaintext ports to the
	// operator and the Instance's own pods with a NetworkPolicy. Optional
	// keeps the plaintext ports open alongside the secure ones.
	Mode string `json:"mode,omitempty"`

	// IssuerRef optionally references an existing cert-manager Issuer or
	// ClusterIssuer to sign the server certificate. When omitted, the provider
	// creates a self-signed CA chain scoped to this Instance.
	IssuerRef *IssuerRef `json:"issuerRef,omitempty"`
}

// IssuerRef references a cert-manager issuer used to sign the server certificate.
type IssuerRef struct {
	// Name is the name of the Issuer or ClusterIssuer.
	Name string `json:"name"`

	// Kind is the issuer kind, either "Issuer" or "ClusterIssuer". Defaults to "Issuer".
	Kind string `json:"kind,omitempty"`

	// Group is the API group of the issuer. Defaults to "cert-manager.io".
	Group string `json:"group,omitempty"`
}
