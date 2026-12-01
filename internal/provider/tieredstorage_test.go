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

package provider

import (
	"cmp"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	commonv1alpha1 "github.com/openeverest/openeverest/v2/api/common/v1alpha1"
	corev1alpha1 "github.com/openeverest/openeverest/v2/api/core/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"

	"github.com/openeverest/provider-altinity-clickhouse/definition/components"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

func coldInstance(params string) *corev1alpha1.Instance {
	instance := newTestInstance("db", "ns", params)
	engine := instance.Spec.Components[common.ComponentEngine]
	engine.Storage = &corev1alpha1.Storage{Size: resource.MustParse("10Gi")}
	instance.Spec.Components[common.ComponentEngine] = engine
	return instance
}

func TestBuildCHIS3TierPathStyle(t *testing.T) {
	bs := testBackupStorage("cold", "cold-creds", "lake", "http://minio:9000", "us-east-1", boolPtr(true), nil)
	c := newTestContext(t, coldInstance(`{"tieredStorage":[{"name":"cold","storageRef":"cold"}]}`), bs)

	chi, err := buildCHI(c, 1)
	require.NoError(t, err)
	s := chi.Spec.Configuration.Settings

	disk := "storage_configuration/disks/s3_cold/"
	assert.Equal(t, "s3", s.Get(disk+"type").String())
	assert.Equal(t, "http://minio:9000/lake/ns/db/cold/", s.Get(disk+"endpoint").String())
	assert.Equal(t, "us-east-1", s.Get(disk+"region").String())
	for _, key := range []string{"access_key_id", "secret_access_key"} {
		require.NotNil(t, s.Get(disk+key))
		assert.True(t, s.Get(disk+key).IsSource(), "%s comes from the credentials Secret, not inlined", key)
	}

	cache := "storage_configuration/disks/s3_cold_cache/"
	assert.Equal(t, "cache", s.Get(cache+"type").String())
	assert.Equal(t, "s3_cold", s.Get(cache+"disk").String())
	assert.Equal(t, "/var/lib/clickhouse/s3_cold_cache/", s.Get(cache+"path").String(), "outside disks/, which the entrypoint would leave root-owned")
	assert.Equal(t, "1073741824", s.Get(cache+"max_size").String(), "10% of 10Gi")

	assert.Equal(t, "default", s.Get("storage_configuration/policies/tiered/volumes/default/disk").String())
	assert.Equal(t, "s3_cold_cache", s.Get("storage_configuration/policies/tiered/volumes/cold/disk").String())
	assert.Equal(t, "1", s.Get("storage_configuration/policies/tiered/volumes/default/volume_priority").String(), "new parts go to hot")
	assert.Equal(t, "2", s.Get("storage_configuration/policies/tiered/volumes/cold/volume_priority").String())
	assert.Nil(t, s.Get("storage_configuration/policies/default"), "the default policy is unchanged")
}

func TestBuildCHIS3TierVirtualHostedAndCache(t *testing.T) {
	bs := testBackupStorage("cold", "cold-creds", "lake", "https://s3.ap-southeast-2.amazonaws.com", "ap-southeast-2", nil, nil)
	c := newTestContext(t, coldInstance(`{"tieredStorage":[{"name":"cold","storageRef":"cold","cachePercent":25}]}`), bs)

	chi, err := buildCHI(c, 1)
	require.NoError(t, err)
	s := chi.Spec.Configuration.Settings
	assert.Equal(t, "https://lake.s3.ap-southeast-2.amazonaws.com/ns/db/cold/", s.Get("storage_configuration/disks/s3_cold/endpoint").String())
	assert.Equal(t, "2684354560", s.Get("storage_configuration/disks/s3_cold_cache/max_size").String(), "25% of 10Gi")
}

func TestBuildCHIWithoutTieredStorage(t *testing.T) {
	chi, err := buildCHI(newTestContext(t, newTestInstance("db", "ns", "")), 1)
	require.NoError(t, err)
	assert.Nil(t, chi.Spec.Configuration.Settings.Get("storage_configuration/disks/s3_cold/type"))
}

func TestResolveS3TiersWaitsForBackupStorage(t *testing.T) {
	_, err := resolveS3Tiers(newTestContext(t, coldInstance(`{"tieredStorage":[{"name":"cold","storageRef":"missing"}]}`)))
	require.Error(t, err)
	assert.True(t, controller.IsWaitError(err), "a missing BackupStorage is waited for, not a failure")
}

func TestBackupConfigSetsObjectDiskPathWithS3Tier(t *testing.T) {
	bs := testBackupStorage("s3-storage", "s3-creds", "my-bucket", "https://s3.example.com", "us-east-1", nil, nil)
	creds := secretWith("s3-creds", map[string]string{"AWS_ACCESS_KEY_ID": "k", "AWS_SECRET_ACCESS_KEY": "s"})
	storages := corev1alpha1.InstanceBackupStorage{StorageRef: commonv1alpha1.ObjectRef{Name: "s3-storage"}}

	for _, tc := range []struct {
		params string
		want   string
	}{
		{params: "", want: ""},
		{params: `{"tieredStorage":[{"name":"cold","storageRef":"s3-storage"}]}`, want: objectDiskPath},
		{params: `{"tieredStorage":[{"name":"lake","storageRef":"s3-storage"}]}`, want: objectDiskPath},
		{params: `{"tieredStorage":[{"name":"warm","size":"1Gi"}]}`, want: ""},
	} {
		c := newTestContext(t, withBackup(coldInstance(tc.params), true, storages), bs, creds)
		require.NoError(t, ensureBackupInfra(c))
		var parsed backupStorageConfigFile
		require.NoError(t, yaml.Unmarshal(storageSecretIn(t, c).Data[BackupStorageConfigKey], &parsed))
		assert.Equal(t, tc.want, parsed.S3.ObjectDiskPath, "params %q", tc.params)
	}
}

func TestBuildCHIStorageTiers(t *testing.T) {
	cold := testBackupStorage("cold", "cold-creds", "lake", "http://minio:9000", "us-east-1", boolPtr(true), nil)
	c := newTestContext(t, coldInstance(`{"tieredStorage":[
		{"name":"warm","size":"100Gi","storageClass":"hdd"},
		{"name":"archive","size":"1Ti"},
		{"name":"lake","storageRef":"cold","cachePercent":5},
		{"name":"cold","storageRef":"cold"}]}`), cold)

	chi, err := buildCHI(c, 1)
	require.NoError(t, err)
	s := chi.Spec.Configuration.Settings

	vol := "storage_configuration/policies/tiered/volumes/"
	for i, want := range [][2]string{{"default", "default"}, {"warm", "warm"}, {"archive", "archive"}, {"lake", "s3_lake_cache"}, {"cold", "s3_cold_cache"}} {
		assert.Equal(t, want[1], s.Get(vol+want[0]+"/disk").String(), "disk of volume %s", want[0])
		assert.Equal(t, strconv.Itoa(i+1), s.Get(vol+want[0]+"/volume_priority").String(), "volumes in order default, tiers")
	}
	assert.Equal(t, "/var/lib/clickhouse/tier_warm/", s.Get("storage_configuration/disks/warm/path").String())
	assert.Equal(t, "http://minio:9000/lake/ns/db/lake/", s.Get("storage_configuration/disks/s3_lake/endpoint").String())
	assert.Equal(t, "536870912", s.Get("storage_configuration/disks/s3_lake_cache/max_size").String(), "5% of 10Gi")
	assert.Equal(t, "http://minio:9000/lake/ns/db/cold/", s.Get("storage_configuration/disks/s3_cold/endpoint").String())

	mounts := chi.Spec.Templates.PodTemplates[0].Spec.Containers[0].VolumeMounts
	assert.Equal(t, []corev1.VolumeMount{
		{Name: "tier-warm", MountPath: "/var/lib/clickhouse/tier_warm"},
		{Name: "tier-archive", MountPath: "/var/lib/clickhouse/tier_archive"},
	}, mounts, "only the tiers on volumes of their own are mounted")

	claims := chi.Spec.Templates.VolumeClaimTemplates
	require.Len(t, claims, 3)
	assert.Equal(t, common.DataVolumeClaimTemplateName, claims[0].Name, "the data volume stays first")
	assert.Equal(t, "tier-warm", claims[1].Name)
	assert.Equal(t, "hdd", *claims[1].Spec.StorageClassName)
	assert.Equal(t, "100Gi", claims[1].Spec.Resources.Requests.Storage().String())
	assert.Nil(t, claims[2].Spec.StorageClassName, "the cluster default")
	assert.Equal(t, claims[0].StorageManagement, claims[1].StorageManagement, "tiers follow storageReclaimPolicy")
}

func TestValidateStorageTiers(t *testing.T) {
	for _, tc := range []struct {
		name, params string
		want         []string
	}{
		{name: "volume then S3", params: `{"tieredStorage":[{"name":"warm","size":"1Gi"},{"name":"lake","storageRef":"s3"}]}`},
		{name: "bad name", params: `{"tieredStorage":[{"name":"Warm_1","size":"1Gi"}]}`, want: []string{"p[0].name"}},
		{name: "default not first", params: `{"tieredStorage":[{"name":"warm","size":"1Gi"},{"name":"default"}]}`, want: []string{"p[1].name"}},
		{name: "default with a size", params: `{"tieredStorage":[{"name":"default","size":"1Gi"}]}`, want: []string{"p[0]"}},
		{name: "default with a bad disk", params: `{"tieredStorage":[{"name":"default","disks":[{"size":"x"}]}]}`, want: []string{"p[0].disks[0].size"}},
		{name: "default alone", params: `{"tieredStorage":[{"name":"default","disks":[{"size":"1Gi"}],"loadBalancing":"least_used"}]}`},
		{name: "duplicate", params: `{"tieredStorage":[{"name":"a","size":"1Gi"},{"name":"a","size":"2Gi"}]}`, want: []string{"p[1].name"}},
		{name: "neither size nor storageRef", params: `{"tieredStorage":[{"name":"a"}]}`, want: []string{"p[0]"}},
		{name: "both size and storageRef", params: `{"tieredStorage":[{"name":"a","size":"1Gi","storageRef":"s3"}]}`, want: []string{"p[0]"}},
		{name: "bad size", params: `{"tieredStorage":[{"name":"a","size":"0"}]}`, want: []string{"p[0].size"}},
		{name: "cache on a volume", params: `{"tieredStorage":[{"name":"a","size":"1Gi","cachePercent":5}]}`, want: []string{"p[0].cachePercent"}},
		{name: "volume after S3", params: `{"tieredStorage":[{"name":"lake","storageRef":"s3"},{"name":"warm","size":"1Gi"}]}`, want: []string{"p[1]"}},
		{name: "caches over 50 percent", params: `{"tieredStorage":[{"name":"lake","storageRef":"s3"},{"name":"cold","storageRef":"s3","cachePercent":45}]}`, want: []string{"p"}},
	} {
		var p components.ClickHouseParameters
		require.NoError(t, json.Unmarshal([]byte(tc.params), &p))
		var got []string
		for _, e := range validateStorageTiers(field.NewPath("p"), p) {
			got = append(got, e.Field)
		}
		assert.Equal(t, tc.want, got, tc.name)
	}
}

func TestValidateStorageTierTransition(t *testing.T) {
	const warm, lake, cold = `{"name":"warm","size":"1Gi","storageClass":"hdd"}`, `{"name":"lake","storageRef":"s3"}`, `{"name":"cold","storageRef":"s3"}`
	tiers := func(t ...string) string { return `{"tieredStorage":[` + strings.Join(t, ",") + `]}` }
	old := tiers(warm, lake, cold)
	for _, tc := range []struct {
		name, old, params string
		wantErr           bool
	}{
		{name: "unchanged", params: old},
		{name: "grown", params: tiers(`{"name":"warm","size":"9Gi","storageClass":"hdd"}`, lake, cold)},
		{name: "tier added at the end", params: tiers(warm, lake, cold, `{"name":"more","storageRef":"s3"}`)},
		{name: "tier inserted", params: tiers(`{"name":"fast","size":"1Gi"}`, warm, lake, cold)},
		{name: "tier removed", params: tiers(warm, lake), wantErr: true},
		{name: "reordered", params: tiers(warm, cold, lake), wantErr: true},
		{name: "volume to S3", params: tiers(`{"name":"warm","storageRef":"s3"}`, lake, cold), wantErr: true},
		{name: "StorageClass changed", params: tiers(`{"name":"warm","size":"1Gi","storageClass":"ssd"}`, lake, cold), wantErr: true},
	} {
		var in, before components.ClickHouseParameters
		require.NoError(t, json.Unmarshal([]byte(tc.params), &in))
		require.NoError(t, json.Unmarshal([]byte(cmp.Or(tc.old, old)), &before))
		errs := validateStorageTierTransition(field.NewPath("p"), in, before)
		assert.Equal(t, tc.wantErr, len(errs) > 0, "%s: %v", tc.name, errs)
	}
}

func TestValidateReferencesStorageTiers(t *testing.T) {
	yes := true
	tiers := func(size string) *corev1alpha1.Instance {
		return coldInstance(`{"tieredStorage":[{"name":"warm","size":"` + size + `","storageClass":"hdd"}]}`)
	}
	live := deployedCHI(t, tiers("100Gi"), 1)
	labels := map[string]string{common.LabelCHIName: "db"}
	data := volume(common.DataVolumeClaimTemplateName+"-chi-db-clickhouse-0-0-0", "local-path", labels)
	warm := volume("tier-warm-chi-db-clickhouse-0-0-0", "hdd", labels)

	for _, tc := range []struct {
		name     string
		instance *corev1alpha1.Instance
		objects  []client.Object
		want     []string
	}{
		{name: "tier grows on its expandable class", instance: tiers("200Gi"),
			objects: []client.Object{live, data, warm, storageClass("hdd", &yes), storageClass("local-path", nil)}},
		{name: "tier grows on a class without expansion", instance: tiers("200Gi"),
			objects: []client.Object{live, data, warm, storageClass("hdd", nil), storageClass("local-path", &yes)},
			want:    []string{"spec.components[engine].parameters.tieredStorage[0].size"}},
		{name: "tier shrinks", instance: tiers("50Gi"), objects: []client.Object{live},
			want: []string{"spec.components[engine].parameters.tieredStorage[0].size"}},
		{name: "S3 tier names a missing BackupStorage", instance: coldInstance(`{"tieredStorage":[{"name":"lake","storageRef":"missing"}]}`),
			want: []string{"spec.components[engine].parameters.tieredStorage[0].storageRef"}},
	} {
		errs, err := New().ValidateReferences(newTestContext(t, tc.instance, tc.objects...))
		require.NoError(t, err)
		var got []string
		for _, e := range errs {
			got = append(got, e.Field)
		}
		assert.Equal(t, tc.want, got, "%s: %v", tc.name, errs)
	}
}

func TestBuildCHIStorageTierDisks(t *testing.T) {
	a := testBackupStorage("a", "a-creds", "lake-a", "http://minio:9000", "", boolPtr(true), nil)
	b := testBackupStorage("b", "b-creds", "lake-b", "http://minio:9000", "", boolPtr(true), nil)
	c := newTestContext(t, coldInstance(`{"tieredStorage":[
		{"name":"warm","loadBalancing":"least_used","disks":[{"size":"100Gi","storageClass":"hdd-a"},{"size":"200Gi","storageClass":"hdd-b"}]},
		{"name":"lake","storageRefs":["a","b"]}]}`), a, b)

	chi, err := buildCHI(c, 1)
	require.NoError(t, err)
	s := chi.Spec.Configuration.Settings
	vol := "storage_configuration/policies/tiered/volumes/"
	assert.Equal(t, []string{"warm", "warm_1"}, s.Get(vol+"warm/disk").VectorOfStrings())
	assert.Equal(t, "least_used", s.Get(vol+"warm/load_balancing").String())
	assert.Equal(t, []string{"s3_lake_cache", "s3_lake_1_cache"}, s.Get(vol+"lake/disk").VectorOfStrings())
	assert.Nil(t, s.Get(vol+"lake/load_balancing"), "round_robin is ClickHouse's default")
	assert.Equal(t, "/var/lib/clickhouse/tier_warm_1/", s.Get("storage_configuration/disks/warm_1/path").String())
	assert.Equal(t, "http://minio:9000/lake-a/ns/db/lake/", s.Get("storage_configuration/disks/s3_lake/endpoint").String())
	assert.Equal(t, "http://minio:9000/lake-b/ns/db/lake_1/", s.Get("storage_configuration/disks/s3_lake_1/endpoint").String())
	assert.Equal(t, "536870912", s.Get("storage_configuration/disks/s3_lake_1_cache/max_size").String(), "10% of 10Gi split between 2 disks")

	claims := chi.Spec.Templates.VolumeClaimTemplates
	require.Len(t, claims, 3)
	assert.Equal(t, "tier-warm", claims[1].Name)
	assert.Equal(t, "tier-warm-1", claims[2].Name)
	assert.Equal(t, "hdd-b", *claims[2].Spec.StorageClassName)
	assert.Equal(t, "200Gi", claims[2].Spec.Resources.Requests.Storage().String())
	assert.Contains(t, chi.Spec.Templates.PodTemplates[0].Spec.Containers[0].VolumeMounts,
		corev1.VolumeMount{Name: "tier-warm-1", MountPath: "/var/lib/clickhouse/tier_warm_1"})
}

func TestValidateStorageTierDisks(t *testing.T) {
	for _, tc := range []struct {
		name, params string
		want         []string
	}{
		{name: "disks and storageRefs", params: `{"tieredStorage":[{"name":"w","disks":[{"size":"1Gi"},{"size":"2Gi"}]},{"name":"s","storageRefs":["a","b"]}]}`},
		{name: "size and disks", params: `{"tieredStorage":[{"name":"w","size":"1Gi","disks":[{"size":"1Gi"}]}]}`, want: []string{"p[0]"}},
		{name: "bad disk size", params: `{"tieredStorage":[{"name":"w","disks":[{"size":"1Gi"},{"size":"x"}]}]}`, want: []string{"p[0].disks[1].size"}},
		{name: "empty ref", params: `{"tieredStorage":[{"name":"s","storageRefs":["a",""]}]}`, want: []string{"p[0].storageRefs[1]"}},
		{name: "bad loadBalancing", params: `{"tieredStorage":[{"name":"w","size":"1Gi","loadBalancing":"random"}]}`, want: []string{"p[0].loadBalancing"}},
	} {
		var p components.ClickHouseParameters
		require.NoError(t, json.Unmarshal([]byte(tc.params), &p))
		var got []string
		for _, e := range validateStorageTiers(field.NewPath("p"), p) {
			got = append(got, e.Field)
		}
		assert.Equal(t, tc.want, got, tc.name)
	}
}

func TestValidateStorageTierDiskTransition(t *testing.T) {
	const old = `{"tieredStorage":[{"name":"warm","size":"1Gi","storageClass":"a"},{"name":"lake","storageRef":"x"}]}`
	for _, tc := range []struct {
		name, params string
		wantErr      bool
	}{
		{name: "size to disks, first kept", params: `{"tieredStorage":[{"name":"warm","disks":[{"size":"1Gi","storageClass":"a"},{"size":"1Gi","storageClass":"b"}]},{"name":"lake","storageRef":"x"}]}`},
		{name: "storageRef to storageRefs, first kept", params: `{"tieredStorage":[{"name":"warm","size":"1Gi","storageClass":"a"},{"name":"lake","storageRefs":["x","y"]}]}`},
		{name: "first disk on another class", params: `{"tieredStorage":[{"name":"warm","disks":[{"size":"1Gi","storageClass":"b"},{"size":"1Gi","storageClass":"a"}]},{"name":"lake","storageRef":"x"}]}`, wantErr: true},
		{name: "BackupStorage changed", params: `{"tieredStorage":[{"name":"warm","size":"1Gi","storageClass":"a"},{"name":"lake","storageRefs":["y","x"]}]}`, wantErr: true},
	} {
		var in, before components.ClickHouseParameters
		require.NoError(t, json.Unmarshal([]byte(tc.params), &in))
		require.NoError(t, json.Unmarshal([]byte(old), &before))
		errs := validateStorageTierTransition(field.NewPath("p"), in, before)
		assert.Equal(t, tc.wantErr, len(errs) > 0, "%s: %v", tc.name, errs)
	}
	var two, one components.ClickHouseParameters
	require.NoError(t, json.Unmarshal([]byte(`{"tieredStorage":[{"name":"warm","disks":[{"size":"1Gi"},{"size":"1Gi"}]}]}`), &two))
	require.NoError(t, json.Unmarshal([]byte(`{"tieredStorage":[{"name":"warm","size":"1Gi"}]}`), &one))
	assert.NotEmpty(t, validateStorageTierTransition(field.NewPath("p"), one, two), "a disk removed")
}

func TestValidateReferencesStorageTierDisks(t *testing.T) {
	yes := true
	inst := func(second string) *corev1alpha1.Instance {
		return coldInstance(`{"tieredStorage":[{"name":"warm","disks":[{"size":"100Gi","storageClass":"a"},{"size":"` + second + `","storageClass":"b"}]}]}`)
	}
	live := deployedCHI(t, inst("100Gi"), 1)
	labels := map[string]string{common.LabelCHIName: "db"}
	first := volume("tier-warm-chi-db-clickhouse-0-0-0", "a", labels)
	second := volume("tier-warm-1-chi-db-clickhouse-0-0-0", "b", labels)

	errs, err := New().ValidateReferences(newTestContext(t, inst("200Gi"), live, first, second, storageClass("a", nil), storageClass("b", &yes)))
	require.NoError(t, err)
	assert.Empty(t, errs, "the second disk's class allows growing; the first disk's is not looked at")

	errs, err = New().ValidateReferences(newTestContext(t, inst("200Gi"), live, first, second, storageClass("a", &yes), storageClass("b", nil)))
	require.NoError(t, err)
	require.Len(t, errs, 1)
	assert.Equal(t, "spec.components[engine].parameters.tieredStorage[0].disks[1].size", errs[0].Field)

	errs, err = New().ValidateReferences(newTestContext(t, coldInstance(`{"tieredStorage":[{"name":"lake","storageRefs":["here","missing"]}]}`),
		testBackupStorage("here", "c", "b", "https://s3.example.com", "", nil, nil)))
	require.NoError(t, err)
	require.Len(t, errs, 1)
	assert.Equal(t, "spec.components[engine].parameters.tieredStorage[0].storageRefs[1]", errs[0].Field)
}

func TestBuildCHIDefaultTierDisks(t *testing.T) {
	c := newTestContext(t, coldInstance(`{"tieredStorage":[
		{"name":"default","loadBalancing":"least_used","disks":[{"size":"50Gi","storageClass":"ssd-b"}]},
		{"name":"warm","size":"100Gi"}]}`))
	chi, err := buildCHI(c, 1)
	require.NoError(t, err)
	s := chi.Spec.Configuration.Settings
	vol := "storage_configuration/policies/tiered/volumes/"
	assert.Equal(t, []string{"default", "default_1"}, s.Get(vol+"default/disk").VectorOfStrings(), "the data volume, then the added disk")
	assert.Equal(t, "least_used", s.Get(vol+"default/load_balancing").String())
	assert.Equal(t, "1", s.Get(vol+"default/volume_priority").String())
	assert.Equal(t, "2", s.Get(vol+"warm/volume_priority").String())
	assert.Nil(t, s.Get("storage_configuration/disks/default"), "ClickHouse's default disk is not redeclared")
	assert.Equal(t, "/var/lib/clickhouse/tier_default_1/", s.Get("storage_configuration/disks/default_1/path").String())

	var names []string
	for _, claim := range chi.Spec.Templates.VolumeClaimTemplates {
		names = append(names, claim.Name)
	}
	assert.Equal(t, []string{common.DataVolumeClaimTemplateName, "tier-default-1", "tier-warm"}, names)
}

func TestValidateDefaultTierTransition(t *testing.T) {
	var none, added, gone components.ClickHouseParameters
	require.NoError(t, json.Unmarshal([]byte(`{"tieredStorage":[{"name":"warm","size":"1Gi"}]}`), &none))
	require.NoError(t, json.Unmarshal([]byte(`{"tieredStorage":[{"name":"default","disks":[{"size":"1Gi"}]},{"name":"warm","size":"1Gi"}]}`), &added))
	require.NoError(t, json.Unmarshal([]byte(`{"tieredStorage":[{"name":"warm","size":"1Gi"}]}`), &gone))
	assert.Empty(t, validateStorageTierTransition(field.NewPath("p"), added, none), "a disk added to the implicit default tier")
	assert.NotEmpty(t, validateStorageTierTransition(field.NewPath("p"), gone, added), "the added disk removed")
}
