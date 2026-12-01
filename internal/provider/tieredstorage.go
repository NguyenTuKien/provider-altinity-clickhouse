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
	"fmt"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"

	chiv1 "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	backupv1alpha1 "github.com/openeverest/openeverest/v2/api/backup/v1alpha1"
	"github.com/openeverest/openeverest/v2/provider-runtime/controller"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation/field"

	"github.com/openeverest/provider-altinity-clickhouse/definition/components"
	"github.com/openeverest/provider-altinity-clickhouse/internal/common"
)

const (
	tieredPolicy        = "tiered"
	defaultCachePercent = 10
	// defaultTier is the first volume: the data volume (ClickHouse's disk
	// "default") and the disks the tier adds. Named "default" so tables on the
	// default policy can switch to the tiered one, which must keep that volume.
	defaultTier = "default"
	maxCachePercent     = 50
	// tierVolumePrefix names the claim templates of tiers on volumes of their own.
	tierVolumePrefix = "tier-"
	// objectDiskPath is where clickhouse-backup copies the parts of S3 disks,
	// inside the backup bucket.
	objectDiskPath = "object_disks"
)

var tierNamePattern = regexp.MustCompile(`^[a-z][a-z0-9]{0,15}$`)

// engineParams returns the engine's parameters.
func engineParams(c *controller.Context) components.ClickHouseParameters {
	var params components.ClickHouseParameters
	_ = c.TryDecodeComponentParameters(c.Instance().Spec.Components[common.ComponentEngine], &params)
	return params
}

// hasS3Tier reports whether any tier is on S3, whose parts backups copy.
func hasS3Tier(c *controller.Context) bool {
	return slices.ContainsFunc(engineParams(c).TieredStorage, isS3Tier)
}

func isS3Tier(t components.StorageTierParameters) bool { return t.StorageRef != "" || len(t.StorageRefs) > 0 }

// policyTiers returns the volumes of the tiered policy in order: the
// default tier first, added when not set, then the others. Nil without tiers.
func policyTiers(p components.ClickHouseParameters) []components.StorageTierParameters {
	tiers := p.TieredStorage
	if len(tiers) > 0 && tiers[0].Name != defaultTier {
		tiers = append([]components.StorageTierParameters{{Name: defaultTier}}, tiers...)
	}
	return tiers
}

// tierDisks returns the volumes of a volume tier: size, or disks. The default
// tier starts with the data volume, as an empty entry.
func tierDisks(t components.StorageTierParameters) []components.TierDiskParameters {
	if t.Name == defaultTier {
		return append([]components.TierDiskParameters{{}}, t.Disks...)
	}
	if t.Size != "" {
		return []components.TierDiskParameters{{Size: t.Size, StorageClass: t.StorageClass}}
	}
	return t.Disks
}

// tierRefs returns the BackupStorages of an S3 tier: storageRef, or storageRefs.
func tierRefs(t components.StorageTierParameters) []string {
	if t.StorageRef != "" {
		return []string{t.StorageRef}
	}
	return t.StorageRefs
}

// diskName names the i-th disk of a tier: the tier name for the first, as
// before tiers had several disks, then <name>_<i>. Tier names have no "_",
// so these never clash with another tier's.
func diskName(tier string, i int) string {
	if i == 0 {
		return tier
	}
	return tier + "_" + strconv.Itoa(i)
}

func s3Disk(tier string) string      { return "s3_" + tier }
func s3CacheDisk(tier string) string { return "s3_" + tier + "_cache" }

// tierPolicyDisks are the disks of the tier's volume in the policy.
func tierPolicyDisks(t components.StorageTierParameters) []string {
	var disks []string
	if isS3Tier(t) {
		for i := range tierRefs(t) {
			disks = append(disks, s3CacheDisk(diskName(t.Name, i)))
		}
		return disks
	}
	for i := range tierDisks(t) {
		disks = append(disks, diskName(t.Name, i))
	}
	return disks
}

// tierMountPath is where a tier's own volume is mounted. Not under disks/:
// the mount point would make disks/ root-owned, and S3 disks keep their
// metadata there.
func tierMountPath(tier string) string { return "/var/lib/clickhouse/tier_" + tier }

// resolveS3Tiers reads the BackupStorages of every S3 tier, by BackupStorage
// name. It returns a WaitError while one is missing, so sync must call it
// directly (the runtime does not unwrap wait errors).
func resolveS3Tiers(c *controller.Context) (map[string]*backupv1alpha1.BackupStorage, error) {
	stores := map[string]*backupv1alpha1.BackupStorage{}
	for _, t := range engineParams(c).TieredStorage {
		for _, ref := range tierRefs(t) {
			if stores[ref] != nil {
				continue
			}
			bs, err := c.BackupStorage(ref)
			if err != nil {
				if apierrors.IsNotFound(err) {
					return nil, controller.WaitFor(fmt.Sprintf("BackupStorage %q for storage tier %q not yet present", ref, t.Name))
				}
				return nil, fmt.Errorf("resolve storage tier %s: %w", t.Name, err)
			}
			if bs.Spec.S3 == nil {
				return nil, fmt.Errorf("storage tier %s: BackupStorage %q is not S3", t.Name, bs.Name)
			}
			if bs.Spec.S3.CredentialsSecretRef.Name == "" {
				return nil, fmt.Errorf("storage tier %s: BackupStorage %q has no credentials Secret", t.Name, bs.Name)
			}
			stores[ref] = bs
		}
	}
	return stores, nil
}

// s3Endpoint is the S3 disk endpoint of a tier: the bucket in the path with
// forcePathStyle, else as a subdomain of the endpoint host.
func s3Endpoint(s3 *backupv1alpha1.BackupStorageS3Spec, namespace, instance, tier string) (string, error) {
	u, err := url.Parse(strings.TrimSuffix(s3.EndpointURL, "/"))
	if err != nil || u.Host == "" {
		return "", fmt.Errorf("storage tier %s: invalid endpointURL %q", tier, s3.EndpointURL)
	}
	prefix := fmt.Sprintf("%s/%s/%s/", namespace, instance, tier)
	if s3.ForcePathStyle != nil && *s3.ForcePathStyle {
		u.Path += "/" + s3.Bucket + "/" + prefix
	} else {
		u.Host = s3.Bucket + "." + u.Host
		u.Path += "/" + prefix
	}
	return u.String(), nil
}

// applyStorageTiers adds the tiered policy and the disks of its tiers to the
// server settings, and returns the mounts and claim templates of the tiers on
// volumes of their own. Without tiers it changes nothing.
func applyStorageTiers(c *controller.Context, settings *chiv1.Settings, storageSize resource.Quantity) (
	[]corev1.VolumeMount, []chiv1.VolumeClaimTemplate, error) {
	tiers := policyTiers(engineParams(c))
	if len(tiers) == 0 {
		return nil, nil, nil
	}
	stores, err := resolveS3Tiers(c)
	if err != nil {
		return nil, nil, err
	}
	var mounts []corev1.VolumeMount
	var claims []chiv1.VolumeClaimTemplate
	policy := "storage_configuration/policies/" + tieredPolicy + "/volumes/"
	// New parts go to the first volume. The operator renders keys sorted, so
	// order the volumes explicitly.
	for i, t := range tiers {
		refs := tierRefs(t)
		for j, ref := range refs {
			// The cache percent is the tier's, split between its disks.
			percent := cmp.Or(t.CachePercent, defaultCachePercent)
			cacheSize := storageSize.Value() * int64(percent) / 100 / int64(len(refs))
			if err := applyS3Disk(settings, diskName(t.Name, j), stores[ref], c.Instance().Namespace, c.Name(), cacheSize); err != nil {
				return nil, nil, err
			}
		}
		for j, d := range tierDisks(t) {
			if t.Name == defaultTier && j == 0 {
				continue // the data volume, ClickHouse's disk "default"
			}
			size, err := resource.ParseQuantity(d.Size)
			if err != nil {
				return nil, nil, fmt.Errorf("storage tier %s: size: %w", t.Name, err)
			}
			name := diskName(t.Name, j)
			settings.Set("storage_configuration/disks/"+name+"/path", chiv1.NewSettingScalar(tierMountPath(name)+"/"))
			mounts = append(mounts, corev1.VolumeMount{Name: tierVolume(name), MountPath: tierMountPath(name)})
			claims = append(claims, chiv1.VolumeClaimTemplate{
				Name:              tierVolume(name),
				StorageManagement: storageManagement(c),
				Spec:              tierClaimSpec(d, size),
			})
		}
		disks := tierPolicyDisks(t)
		if len(disks) == 1 {
			settings.Set(policy+t.Name+"/disk", chiv1.NewSettingScalar(disks[0]))
		} else {
			settings.Set(policy+t.Name+"/disk", chiv1.NewSettingVector(disks))
		}
		if t.LoadBalancing != "" {
			settings.Set(policy+t.Name+"/load_balancing", chiv1.NewSettingScalar(t.LoadBalancing))
		}
		settings.Set(policy+t.Name+"/volume_priority", chiv1.NewSettingScalar(strconv.Itoa(i+1)))
	}
	return mounts, claims, nil
}

// tierVolume names the claim template of a tier disk: tier-<disk>, with "-"
// for "_", which volume names do not allow.
func tierVolume(disk string) string { return tierVolumePrefix + strings.ReplaceAll(disk, "_", "-") }

func tierClaimSpec(t components.TierDiskParameters, size resource.Quantity) corev1.PersistentVolumeClaimSpec {
	spec := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: size}},
	}
	if t.StorageClass != "" {
		spec.StorageClassName = &t.StorageClass
	}
	return spec
}

// applyS3Disk adds an S3 disk of a tier and its read cache to the server settings.
// Credentials come from the BackupStorage's Secret as environment variables,
// never inlined.
// shortcut: verifyTLS=false is not honoured (ClickHouse has no per-disk switch); use a trusted endpoint.
func applyS3Disk(settings *chiv1.Settings, name string, bs *backupv1alpha1.BackupStorage,
	namespace, instance string, cacheSize int64) error {
	endpoint, err := s3Endpoint(bs.Spec.S3, namespace, instance, name)
	if err != nil {
		return err
	}
	disk := "storage_configuration/disks/" + s3Disk(name) + "/"
	secret := bs.Spec.S3.CredentialsSecretRef.Name
	settings.Set(disk+"type", chiv1.NewSettingScalar("s3"))
	settings.Set(disk+"endpoint", chiv1.NewSettingScalar(endpoint))
	settings.Set(disk+"access_key_id", secretSetting(secret, "AWS_ACCESS_KEY_ID"))
	settings.Set(disk+"secret_access_key", secretSetting(secret, "AWS_SECRET_ACCESS_KEY"))
	if bs.Spec.S3.Region != "" {
		settings.Set(disk+"region", chiv1.NewSettingScalar(bs.Spec.S3.Region))
	}

	cache := "storage_configuration/disks/" + s3CacheDisk(name) + "/"
	settings.Set(cache+"type", chiv1.NewSettingScalar("cache"))
	settings.Set(cache+"disk", chiv1.NewSettingScalar(s3Disk(name)))
	// Not under disks/: the image entrypoint creates the cache path as root and
	// chowns only the leaf, leaving disks/ root-owned so ClickHouse cannot create
	// the S3 disk's metadata directory there and crashes on start.
	settings.Set(cache+"path", chiv1.NewSettingScalar("/var/lib/clickhouse/"+s3CacheDisk(name)+"/"))
	settings.Set(cache+"max_size", chiv1.NewSettingScalar(strconv.FormatInt(cacheSize, 10)))
	return nil
}

// validateStorageTiers checks the tieredStorage parameters: names, one form
// per tier, volumes before S3, and the caches together within the limit.
func validateStorageTiers(path *field.Path, p components.ClickHouseParameters) field.ErrorList {
	var errs field.ErrorList
	seen := map[string]bool{}
	afterS3 := false
	for i, t := range p.TieredStorage {
		tp := path.Index(i)
		switch {
		case !tierNamePattern.MatchString(t.Name):
			errs = append(errs, field.Invalid(tp.Child("name"), t.Name,
				"must be lowercase letters and digits, start with a letter, at most 16 characters"))
		case t.Name == defaultTier && i > 0:
			errs = append(errs, field.Invalid(tp.Child("name"), t.Name, "only the first tier can be the default one"))
		case seen[t.Name]:
			errs = append(errs, field.Duplicate(tp.Child("name"), t.Name))
		}
		seen[t.Name] = true
		if t.LoadBalancing != "" && !slices.Contains(loadBalancings, t.LoadBalancing) {
			errs = append(errs, field.NotSupported(tp.Child("loadBalancing"), t.LoadBalancing, loadBalancings))
		}

		if t.Name == defaultTier {
			if t.Size != "" || t.StorageClass != "" || isS3Tier(t) || t.CachePercent != 0 {
				errs = append(errs, field.Invalid(tp, t.Name,
					"the default tier is the data volume (spec.components[engine].storage) and the disks it adds: set only disks and loadBalancing"))
			}
			errs = append(errs, validateTierDisks(tp, t)...)
			continue
		}
		forms := 0
		for _, set := range []bool{t.Size != "", len(t.Disks) > 0, t.StorageRef != "", len(t.StorageRefs) > 0} {
			if set {
				forms++
			}
		}
		if forms != 1 {
			errs = append(errs, field.Invalid(tp, t.Name,
				"set one of size or disks, for volumes of its own, or storageRef or storageRefs, for S3"))
			continue
		}
		if isS3Tier(t) {
			afterS3 = true
			for j, ref := range tierRefs(t) {
				if strings.TrimSpace(ref) == "" {
					rp := tp.Child("storageRef")
					if t.StorageRef == "" {
						rp = tp.Child("storageRefs").Index(j)
					}
					errs = append(errs, field.Required(rp, "name a BackupStorage"))
				}
			}
			if t.CachePercent != 0 && (t.CachePercent < 1 || t.CachePercent > maxCachePercent) {
				errs = append(errs, field.Invalid(tp.Child("cachePercent"), t.CachePercent, "must be between 1 and 50"))
			}
			continue
		}
		errs = append(errs, validateTierDisks(tp, t)...)
		if t.CachePercent != 0 {
			errs = append(errs, field.Forbidden(tp.Child("cachePercent"), "only S3 tiers have a cache"))
		}
		if afterS3 {
			errs = append(errs, field.Invalid(tp, t.Name, "a volume tier cannot follow an S3 tier: data would move back from S3"))
		}
	}
	total, s3Tiers := 0, 0
	for _, t := range p.TieredStorage {
		if isS3Tier(t) {
			total += cmp.Or(t.CachePercent, defaultCachePercent)
			s3Tiers++
		}
	}
	// One S3 tier is checked by its own cachePercent bound.
	if s3Tiers > 1 && total > maxCachePercent {
		errs = append(errs, field.Invalid(path, total,
			"the caches of the S3 tiers take more than 50 percent of the engine storage together"))
	}
	return errs
}

var loadBalancings = []string{"round_robin", "least_used"}

// validateTierDisks checks the sizes of a volume tier's disks.
func validateTierDisks(tp *field.Path, t components.StorageTierParameters) field.ErrorList {
	var errs field.ErrorList
	for j, d := range tierDisks(t) {
		if t.Name == defaultTier && j == 0 {
			continue
		}
		sp := tp.Child("size")
		if t.Size == "" {
			sp = tp.Child("disks").Index(j - btoi(t.Name == defaultTier)).Child("size")
		}
		if size, err := resource.ParseQuantity(d.Size); err != nil || size.Sign() <= 0 {
			errs = append(errs, field.Invalid(sp, d.Size, "must be a positive quantity such as 500Gi"))
		}
	}
	return errs
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

// validateStorageTierTransition rejects removing or reordering a deployed
// tier, changing it between volumes and S3, and removing or changing its
// disks: ClickHouse does not load tables with parts on a disk the policy
// lost, and a disk moved to another StorageClass or bucket loses its parts.
func validateStorageTierTransition(path *field.Path, in, old components.ClickHouseParameters) field.ErrorList {
	oldTiers, newTiers := policyTiers(old), policyTiers(in)
	index := map[string]int{}
	for i, t := range newTiers {
		index[t.Name] = i
	}
	var errs field.ErrorList
	last := -1
	for _, o := range oldTiers {
		i, ok := index[o.Name]
		if !ok {
			errs = append(errs, field.Forbidden(path, fmt.Sprintf(
				"cannot remove tier %q: tables with parts on it would no longer load", o.Name)))
			continue
		}
		n := newTiers[i]
		switch {
		case i < last:
			errs = append(errs, field.Forbidden(path, fmt.Sprintf("cannot move tier %q before an older tier", o.Name)))
		case isS3Tier(o) != isS3Tier(n):
			errs = append(errs, field.Forbidden(path, fmt.Sprintf("cannot change tier %q between volumes and S3", o.Name)))
		case isS3Tier(o):
			if oldRefs := tierRefs(o); len(tierRefs(n)) < len(oldRefs) || !slices.Equal(tierRefs(n)[:len(oldRefs)], oldRefs) {
				errs = append(errs, field.Forbidden(path, fmt.Sprintf(
					"cannot remove or change the BackupStorages of tier %q, only add some at the end", o.Name)))
			}
		default:
			oldDisks, newDisks := tierDisks(o), tierDisks(n)
			if len(newDisks) < len(oldDisks) {
				errs = append(errs, field.Forbidden(path, fmt.Sprintf("cannot remove disks of tier %q, only add some at the end", o.Name)))
				break
			}
			for j := range oldDisks {
				if oldDisks[j].StorageClass != newDisks[j].StorageClass {
					errs = append(errs, field.Forbidden(path, fmt.Sprintf("cannot change the StorageClass of disk %d of tier %q", j, o.Name)))
				}
			}
		}
		last = max(last, i)
	}
	return errs
}
