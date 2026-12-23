// Copyright 2019 Altinity Ltd and/or its affiliates. All rights reserved.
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

package chi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"maps"
	"testing"

	"github.com/stretchr/testify/require"
	core "k8s.io/api/core/v1"
	apiErrors "k8s.io/apimachinery/pkg/api/errors"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	api "github.com/altinity/clickhouse-operator/pkg/apis/clickhouse.altinity.com/v1"
	"github.com/altinity/clickhouse-operator/pkg/apis/common/types"
	"github.com/altinity/clickhouse-operator/pkg/controller/common"
	a "github.com/altinity/clickhouse-operator/pkg/controller/common/announcer"
	"github.com/altinity/clickhouse-operator/pkg/interfaces"
	"github.com/altinity/clickhouse-operator/pkg/model/chi/config"
	chiNormalizer "github.com/altinity/clickhouse-operator/pkg/model/chi/normalizer"
	commonNormalizer "github.com/altinity/clickhouse-operator/pkg/model/common/normalizer"
	"github.com/altinity/clickhouse-operator/pkg/model/managers"
)

func TestShouldDeleteUnreferencedSecret(t *testing.T) {
	const (
		name = "chi-demo-users"
		uid  = k8stypes.UID("chi-uid")
	)
	owned := controlledSecret(name, "demo", uid)
	owner := chiOwner("demo", uid)

	projected := &core.Pod{
		Spec: core.PodSpec{
			Volumes: []core.Volume{{
				Name: name,
				VolumeSource: core.VolumeSource{
					Projected: &core.ProjectedVolumeSource{
						Sources: []core.VolumeProjection{{
							Secret: &core.SecretProjection{
								LocalObjectReference: core.LocalObjectReference{Name: name},
							},
						}},
					},
				},
			}},
		},
	}
	other := &core.Pod{
		Spec: core.PodSpec{
			Volumes: []core.Volume{{
				VolumeSource: core.VolumeSource{
					Secret: &core.SecretVolumeSource{SecretName: "other"},
				},
			}},
		},
	}

	require.False(t, shouldDeleteUnreferencedSecret(owned, owner, []*core.Pod{projected}))
	require.True(t, shouldDeleteUnreferencedSecret(owned, owner, []*core.Pod{other}))
	require.True(t, shouldDeleteUnreferencedSecret(owned, owner, nil))
	require.False(t, shouldDeleteUnreferencedSecret(owned, chiOwner("demo", ""), nil))
	require.False(t, shouldDeleteUnreferencedSecret(owned, chiOwner("other-chi", k8stypes.UID("other-uid")), nil))
	require.True(t, shouldDeleteUnreferencedSecret(owned, chiOwner("renamed", uid), nil))
	require.False(t, shouldDeleteUnreferencedSecret(&core.Secret{ObjectMeta: meta.ObjectMeta{Name: name}}, owner, nil))

	notController := controlledSecret(name, "demo", uid)
	notController.OwnerReferences[0].Controller = nil
	require.False(t, shouldDeleteUnreferencedSecret(notController, owner, nil))
}

// A Secret that happens to have the generated name is not the operator's to overwrite.
func TestReconcileHotReloadSecretDataOwnership(t *testing.T) {
	cr := newBackupSecretCR(t, nil)
	cr.UID = "chi-uid"
	generated := func() *core.Secret {
		w := newBackupSecretWorker(&backupSecretFakeSecret{}, cr)
		return w.task.Creator().CreateHotReloadUsersSecret("users.xml", "old")
	}
	for name, tc := range map[string]struct {
		modify  func(*core.Secret)
		managed bool
	}{
		"generated":                               {func(*core.Secret) {}, true},
		"generated without owner references":      {func(s *core.Secret) { s.OwnerReferences = nil }, true},
		"generated for a deleted CR of that name": {func(s *core.Secret) { s.OwnerReferences[0].UID = "old-uid" }, true},
		"generated without labels":                {func(s *core.Secret) { s.Labels = nil }, true},
		"created by the user":                     {func(s *core.Secret) { s.Labels, s.OwnerReferences = nil, nil }, false},
		"created by the user, labelled for the CR": {func(s *core.Secret) {
			s.Labels = map[string]string{"clickhouse.altinity.com/chi": cr.Name}
			s.OwnerReferences = nil
		}, false},
	} {
		t.Run(name, func(t *testing.T) {
			existing := generated()
			tc.modify(existing)
			fake := &backupSecretFakeSecret{secrets: map[string]*core.Secret{existing.Name: existing}}
			w := newBackupSecretWorker(fake, cr)
			desired := w.task.Creator().CreateHotReloadUsersSecret("users.xml", "new")

			err := w.reconcileHotReloadSecretData(context.Background(), cr, desired)
			if tc.managed {
				require.NoError(t, err)
				require.Equal(t, "new", string(fake.secrets[existing.Name].Data["users.xml"]))
				return
			}
			require.ErrorContains(t, err, "not managed by this installation")
			require.Zero(t, fake.updates)
			require.Equal(t, "old", string(fake.secrets[existing.Name].Data["users.xml"]))
			require.Equal(t, 1, w.task.RegistryFailed().NumSecret())
		})
	}
}

func controlledSecret(name, ownerName string, uid k8stypes.UID) *core.Secret {
	controller := true
	return &core.Secret{
		ObjectMeta: meta.ObjectMeta{
			Name: name,
			OwnerReferences: []meta.OwnerReference{{
				Kind:       "ClickHouseInstallation",
				Name:       ownerName,
				UID:        uid,
				Controller: &controller,
			}},
		},
	}
}

func chiOwner(name string, uid k8stypes.UID) *api.ClickHouseInstallation {
	cr := &api.ClickHouseInstallation{}
	cr.Name = name
	cr.UID = uid
	return cr
}

// backupSecretFakeSecret keeps Secrets the way the API server does - StringData lands in Data - and panics
// on delete: the backup Secret's values must survive every reconcile, so nothing may ever delete it.
type backupSecretFakeSecret struct {
	secrets map[string]*core.Secret
	getErr  error
	gets    int
	creates int
	updates int
}

func (f *backupSecretFakeSecret) Get(ctx context.Context, params ...any) (*core.Secret, error) {
	f.gets++
	name := params[0].(*core.Secret).Name
	if f.getErr != nil {
		return nil, f.getErr
	}
	secret, ok := f.secrets[name]
	if !ok {
		return nil, apiErrors.NewNotFound(core.Resource("secrets"), name)
	}
	return secret.DeepCopy(), nil
}

func (f *backupSecretFakeSecret) Create(ctx context.Context, secret *core.Secret) (*core.Secret, error) {
	f.creates++
	stored := secret.DeepCopy()
	if stored.Data == nil {
		stored.Data = make(map[string][]byte)
	}
	for key, value := range stored.StringData {
		stored.Data[key] = []byte(value)
	}
	stored.StringData = nil
	f.secrets[secret.Name] = stored
	return stored.DeepCopy(), nil
}

func (f *backupSecretFakeSecret) Update(ctx context.Context, secret *core.Secret) (*core.Secret, error) {
	f.updates++
	f.secrets[secret.Name] = secret.DeepCopy()
	return secret.DeepCopy(), nil
}

func (f *backupSecretFakeSecret) Delete(ctx context.Context, namespace, name string) error {
	panic("the backup Secret must never be deleted by a reconcile")
}

func (f *backupSecretFakeSecret) List(ctx context.Context, namespace string, opts meta.ListOptions) ([]core.Secret, error) {
	return nil, nil
}

// backupSecretFakeKube exposes Secret() only. IKube is embedded as a nil interface, so reaching any
// other accessor panics.
type backupSecretFakeKube struct {
	interfaces.IKube
	secret interfaces.IKubeSecret
}

func (k *backupSecretFakeKube) Secret() interfaces.IKubeSecret { return k.secret }

// testStorageSecret is the storage Secret enabledBackup names, without which backup stays off
const testStorageSecret = "s3-credentials"

// enabledBackup turns backup on with a storage Secret
func enabledBackup() *api.ClusterBackup {
	return &api.ClusterBackup{
		Enabled:       types.NewStringBool(true),
		StorageConfig: api.NewStorageConfig(testStorageSecret, "config.yml"),
	}
}

func newBackupSecretCR(t *testing.T, backup *api.ClusterBackup) *api.ClickHouseInstallation {
	t.Helper()
	cr := &api.ClickHouseInstallation{}
	cr.Name = "chi-backup"
	cr.Namespace = "ns"
	cr.Spec.Backup = backup
	cr.Spec.Configuration = &api.Configuration{Clusters: []*api.Cluster{{Name: "c"}}}
	normalized, err := chiNormalizer.New(nil).CreateTemplated(cr, commonNormalizer.NewOptions[api.ClickHouseInstallation]())
	require.NoError(t, err)
	return normalized
}

// newBackupSecretWorker wires a worker the way a reconcile does: a fresh task, and thus a fresh creator
// generating fresh random values, on every call.
func newBackupSecretWorker(fake *backupSecretFakeSecret, cr *api.ClickHouseInstallation) *worker {
	w := &worker{
		c: &Controller{kube: &backupSecretFakeKube{secret: fake}, namer: managers.NewNameManager(managers.NameManagerTypeClickHouse)},
		a: a.NewAnnouncer(nil, nil),
	}
	w.task = common.NewTask(w.buildCreator(cr), w.buildCreator(nil))
	return w
}

// The backup Secret is created once with random credentials and never regenerated: ClickHouse, the
// sidecars and the backup Jobs pick its values up at different times, so a changed password would lock
// one out of the other. An existing Secret only gets the keys it lacks.
func TestReconcileBackupSecretKeepsValues(t *testing.T) {
	ctx := context.Background()
	cr := newBackupSecretCR(t, enabledBackup())
	fake := &backupSecretFakeSecret{secrets: map[string]*core.Secret{}}
	secretName := cr.GetName() + "-auto-backup-secret"

	w := newBackupSecretWorker(fake, cr)
	require.NoError(t, w.reconcileBackupSecret(ctx, cr))
	require.Equal(t, 1, fake.creates)
	created := fake.secrets[secretName]
	require.NotNil(t, created, "the backup Secret must be created")
	require.True(t, w.task.RegistryReconciled().HasSecret(created.GetObjectMeta()), "an unregistered Secret is purged as unknown")
	require.Len(t, created.OwnerReferences, 1)
	require.Equal(t, cr.GetName(), created.OwnerReferences[0].Name, "the Secret is owned by the installation")

	data := created.Data
	apiUsername := string(data[config.ClickHouseBackupSecretKeyAPIUsername])
	apiPassword := string(data[config.ClickHouseBackupSecretKeyAPIPassword])
	require.GreaterOrEqual(t, len(apiUsername), 20)
	require.GreaterOrEqual(t, len(apiPassword), 20)
	require.NotEqual(t, apiUsername, apiPassword, "the username and the password must be independent")
	require.NotContains(t, data, config.ClickHouseBackupSecretKeyClickHouseUsername, "the ClickHouse credentials are the user's to set")
	require.NotContains(t, data, config.ClickHouseBackupSecretKeyClickHousePassword, "the ClickHouse credentials are the user's to set")
	initial := maps.Clone(data)

	// The next reconcile generates new candidate values, which must not replace the existing ones
	w = newBackupSecretWorker(fake, cr)
	require.NoError(t, w.reconcileBackupSecret(ctx, cr))
	require.Equal(t, 1, fake.creates)
	require.Zero(t, fake.updates, "a complete Secret needs no update")
	require.Equal(t, initial, fake.secrets[secretName].Data)
	require.True(t, w.task.RegistryReconciled().HasSecret(created.GetObjectMeta()))

	// A Secret missing a key, or holding it empty, gets just that key; the ClickHouse credentials the user set, or
	// left empty, stay as they are
	delete(fake.secrets[secretName].Data, config.ClickHouseBackupSecretKeyAPIPassword)
	fake.secrets[secretName].Data[config.ClickHouseBackupSecretKeyClickHouseUsername] = nil
	fake.secrets[secretName].Data[config.ClickHouseBackupSecretKeyClickHousePassword] = []byte("set-by-user")
	w = newBackupSecretWorker(fake, cr)
	require.NoError(t, w.reconcileBackupSecret(ctx, cr))
	require.Equal(t, 1, fake.updates)
	repaired := fake.secrets[secretName].Data
	require.NotEmpty(t, repaired[config.ClickHouseBackupSecretKeyAPIPassword])
	require.Empty(t, repaired[config.ClickHouseBackupSecretKeyClickHouseUsername])
	require.Equal(t, "set-by-user", string(repaired[config.ClickHouseBackupSecretKeyClickHousePassword]))
	require.Equal(t, initial[config.ClickHouseBackupSecretKeyAPIUsername], repaired[config.ClickHouseBackupSecretKeyAPIUsername])
}

// Only NotFound proves the Secret is absent. Any other error reading it means "unable to tell", and
// recreating the Secret then would replace live credentials.
func TestReconcileBackupSecretGetError(t *testing.T) {
	cr := newBackupSecretCR(t, enabledBackup())
	fake := &backupSecretFakeSecret{
		secrets: map[string]*core.Secret{},
		getErr:  apiErrors.NewInternalError(errors.New("etcd unavailable")),
	}

	w := newBackupSecretWorker(fake, cr)
	require.Error(t, w.reconcileBackupSecret(context.Background(), cr))
	require.Zero(t, fake.creates)
	require.Zero(t, fake.updates)
	require.Equal(t, 1, w.task.RegistryFailed().NumSecret())
}

// Without any backup-enabled cluster there is no backup Secret to reconcile.
func TestReconcileBackupSecretDisabled(t *testing.T) {
	cr := newBackupSecretCR(t, nil)
	fake := &backupSecretFakeSecret{secrets: map[string]*core.Secret{}}

	w := newBackupSecretWorker(fake, cr)
	require.NoError(t, w.reconcileBackupSecret(context.Background(), cr))
	require.Zero(t, fake.gets)
	require.Empty(t, fake.secrets)
}

// The normalizer takes the backup user's password from the backup Secret, so the Secret is made complete
// before the CR is normalized for reconcile, and a CR normalized before that is normalized anew - once,
// and only when the Secret actually changed, which is reported so that the reconcile goes on to apply it.
func TestPrepareBackupSecretNormalizesAnew(t *testing.T) {
	ctx := context.Background()
	fake := &backupSecretFakeSecret{secrets: map[string]*core.Secret{}}
	normalizer := chiNormalizer.New(func(namespace, name string) (*core.Secret, error) {
		return fake.Get(ctx, &core.Secret{ObjectMeta: meta.ObjectMeta{Namespace: namespace, Name: name}})
	})

	raw := &api.ClickHouseInstallation{}
	raw.Name = "chi-backup"
	raw.Namespace = "ns"
	raw.Spec.Configuration = &api.Configuration{Clusters: []*api.Cluster{
		{Name: "c", Backup: enabledBackup()},
	}}
	secretName := raw.GetName() + "-auto-backup-secret"
	normalizations := 0
	normalize := func() *api.ClickHouseInstallation {
		normalizations++
		cr, err := normalizer.CreateTemplated(raw, commonNormalizer.NewOptions[api.ClickHouseInstallation]())
		require.NoError(t, err)
		return cr
	}
	backupUserHash := func(cr *api.ClickHouseInstallation) string {
		return cr.GetSpecT().GetConfiguration().GetUsers().Get(testBackupUsername + "/password_sha256_hex").String()
	}
	prepare := func(cr *api.ClickHouseInstallation, wantChanged bool) *api.ClickHouseInstallation {
		w := newBackupSecretWorker(fake, cr)
		prepared, changed := w.prepareBackupSecret(ctx, cr, normalize)
		require.Equal(t, wantChanged, changed, "Secret reported changed")
		return prepared
	}

	// First reconcile: the Secret does not exist yet; the operator creates it without ClickHouse credentials, so
	// the CR comes without the backup user still
	cr := normalize()
	require.Empty(t, backupUserHash(cr))
	cr = prepare(cr, true)
	require.Equal(t, 1, fake.creates)
	require.Equal(t, 2, normalizations, "a CR normalized before the Secret existed must be normalized anew")
	require.Empty(t, backupUserHash(cr), "no ClickHouse credentials, no backup user")

	// The user sets the ClickHouse credentials: the backup user authenticates with them
	fake.secrets[secretName].Data[config.ClickHouseBackupSecretKeyClickHouseUsername] = []byte(testBackupUsername)
	fake.secrets[secretName].Data[config.ClickHouseBackupSecretKeyClickHousePassword] = []byte("set-by-user")
	hash := sha256.Sum256([]byte("set-by-user"))
	initial := maps.Clone(fake.secrets[secretName].Data)

	// Next reconcile: the Secret is complete, nothing is created and nothing is normalized anew
	cr = normalize()
	require.Same(t, cr, prepare(cr, false))
	require.Equal(t, hex.EncodeToString(hash[:]), backupUserHash(cr), "the backup user authenticates with the Secret's password")
	require.Equal(t, 3, normalizations)
	require.Equal(t, 1, fake.creates)
	require.Zero(t, fake.updates)
	require.Equal(t, initial, fake.secrets[secretName].Data)

	// A Secret that lost a key gets just that key back, and the user's password stays what it was
	delete(fake.secrets[secretName].Data, config.ClickHouseBackupSecretKeyAPIPassword)
	cr = prepare(normalize(), true)
	require.Equal(t, 1, fake.updates)
	require.Equal(t, 5, normalizations)
	require.Equal(t, hex.EncodeToString(hash[:]), backupUserHash(cr))
	require.Equal(t, initial[config.ClickHouseBackupSecretKeyClickHousePassword], fake.secrets[secretName].Data[config.ClickHouseBackupSecretKeyClickHousePassword])
}

// A suspended CR is not reconciled, so its backup Secret is not created or completed either: the sidecars would restart
// with the new values while the users config keeps the old password, locking them out of ClickHouse until the CR is
// resumed - which reconciles it, the Secret included.
func TestPrepareBackupSecretLeavesSuspendedCR(t *testing.T) {
	cr := newBackupSecretCR(t, enabledBackup())
	cr.Spec.Suspend = types.NewStringBool(true)
	fake := &backupSecretFakeSecret{secrets: map[string]*core.Secret{}}

	w := newBackupSecretWorker(fake, cr)
	prepared, changed := w.prepareBackupSecret(context.Background(), cr, func() *api.ClickHouseInstallation {
		require.Fail(t, "a suspended CR is not normalized anew")
		return nil
	})
	require.Same(t, cr, prepared)
	require.False(t, changed)
	require.Zero(t, fake.gets)
	require.Empty(t, fake.secrets)
}

func TestPodReferencesConfigMap(t *testing.T) {
	const name = "chi-chi-common-usersd"
	plain := &core.Pod{Spec: core.PodSpec{Volumes: []core.Volume{{
		VolumeSource: core.VolumeSource{ConfigMap: &core.ConfigMapVolumeSource{
			LocalObjectReference: core.LocalObjectReference{Name: name},
		}},
	}}}}
	projected := &core.Pod{Spec: core.PodSpec{Volumes: []core.Volume{{
		VolumeSource: core.VolumeSource{Projected: &core.ProjectedVolumeSource{Sources: []core.VolumeProjection{
			{ConfigMap: &core.ConfigMapProjection{LocalObjectReference: core.LocalObjectReference{Name: name}}},
		}}},
	}}}}
	require.True(t, podReferencesConfigMap(plain, name))
	require.True(t, podReferencesConfigMap(projected, name))
	require.False(t, podReferencesConfigMap(projected, "chi-chi-hot-usersd"))
	require.False(t, podReferencesConfigMap(nil, name))
}
