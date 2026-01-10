/*
Copyright 2024 The KCP Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package options

import (
	cryptorand "crypto/rand"
	"crypto/rsa"
	"fmt"
	"os"
	"path/filepath"

	etcdoptions "github.com/kcp-dev/embeddedetcd/options"

	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apiserver/pkg/admission"
	utilfeature "k8s.io/apiserver/pkg/util/feature"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/util/keyutil"
	cliflag "k8s.io/component-base/cli/flag"
	"k8s.io/klog/v2"
	controlplaneapiserveroptions "k8s.io/kubernetes/pkg/controlplane/apiserver/options"
	"k8s.io/kubernetes/pkg/features"
	kubeoptions "k8s.io/kubernetes/pkg/kubeapiserver/options"
	"k8s.io/kubernetes/pkg/serviceaccount"

	"github.com/kcp-dev/generic-controlplane/server/batteries"
	"github.com/kcp-dev/generic-controlplane/server/tokengetter"
)

// Options holds the configuration for the generic controlplane server.
type Options struct {
	GenericControlPlane controlplaneapiserveroptions.Options
	EmbeddedEtcd        etcdoptions.Options
	Storage             StorageOptions // Simplified S3 storage configuration
	Kine                KineOptions    // Internal: derived from Storage
	Litestream          LitestreamOptions    // Internal: derived from Storage
	AdminAuthentication AdminAuthentication
	Batteries           batteries.Options

	Extra ExtraOptions
}

// StorageOptions holds simplified S3-based storage configuration.
// When S3Enabled is true, it automatically configures Kine + Litestream internally.
type StorageOptions struct {
	S3Enabled         bool
	S3Bucket          string
	S3Path            string
	S3Region          string
	S3AccessKeyID     string
	S3SecretAccessKey string
	S3Endpoint        string // Custom S3 endpoint (for MinIO, Versity, etc.)
}

// ExtraOptions holds the extra configuration for the generic controlplane server.
type ExtraOptions struct {
	RootDir string
}

// KineOptions holds the configuration for Kine (etcd API shim over SQLite).
type KineOptions struct {
	Enabled       bool
	Endpoint      string // SQLite file path, e.g., "sqlite:///var/lib/milo/state.db"
	ListenAddress string // Kine's etcd API endpoint, default "127.0.0.1:2379"
}

// LitestreamOptions holds the configuration for Litestream replication.
type LitestreamOptions struct {
	Enabled         bool
	ReplicaURL      string // e.g., "s3://bucket/path"
	AccessKeyID     string
	SecretAccessKey string
	Region          string
	Endpoint        string // Custom S3 endpoint (for MinIO, Versity, etc.)
}

type completedOptions struct {
	GenericControlPlane controlplaneapiserveroptions.CompletedOptions
	EmbeddedEtcd        etcdoptions.CompletedOptions
	Kine                KineOptions
	Litestream          LitestreamOptions
	AdminAuthentication AdminAuthentication
	Batteries           batteries.CompletedOptions

	Extra ExtraOptions
}

// CompletedOptions holds the completed configuration for the generic controlplane server.
type CompletedOptions struct {
	*completedOptions
}

// NewOptions creates a new Options with default parameters.
func NewOptions(rootDir string) *Options {
	o := &Options{
		GenericControlPlane: *controlplaneapiserveroptions.NewOptions(),
		EmbeddedEtcd:        *etcdoptions.NewOptions(rootDir),
		Storage: StorageOptions{
			S3Enabled: false,
			S3Region:  "us-east-1",
		},
		// Internal options - will be derived from Storage in Complete()
		Kine: KineOptions{
			Enabled:       false,
			Endpoint:      "sqlite://" + filepath.Join(rootDir, "state.db"),
			ListenAddress: "127.0.0.1:2379",
		},
		Litestream: LitestreamOptions{
			Enabled: false,
		},
		AdminAuthentication: *NewAdminAuthentication(rootDir),
		Batteries:           batteries.New(),
		Extra: ExtraOptions{
			RootDir: rootDir,
		},
	}

	// Disable node related features to prevent the need for informers.
	utilfeature.DefaultMutableFeatureGate.OverrideDefault(features.ServiceAccountTokenNodeBindingValidation, false)
	utilfeature.DefaultMutableFeatureGate.OverrideDefault(features.ServiceAccountTokenNodeBinding, false)

	factory := func(factory informers.SharedInformerFactory) serviceaccount.ServiceAccountTokenGetter {
		return tokengetter.NewGetterFromClient(factory.Core().V1().Secrets().Lister(), factory.Core().V1().ServiceAccounts().Lister())
	}

	// override for standalone mode
	o.GenericControlPlane.SecureServing.ServerCert.CertDirectory = rootDir
	// We use KCP form of the authentication options as it does not contain nodes and pods
	// informers.
	o.GenericControlPlane.Authentication = kubeoptions.NewBuiltInAuthenticationOptions().
		WithAnonymous().
		WithBootstrapToken().
		WithClientCert().
		WithOIDC().
		WithRequestHeader().
		WithServiceAccounts().
		WithTokenFile().
		WithWebHook()

	o.GenericControlPlane.Authentication.ServiceAccounts.OptionalTokenGetter = factory

	o.GenericControlPlane.Authentication.ServiceAccounts.Issuers = []string{"https://gcp.default.svc"}
	o.GenericControlPlane.Etcd.StorageConfig.Transport.ServerList = []string{"embedded"}
	o.GenericControlPlane.Features.EnablePriorityAndFairness = false
	// turn on the watch cache
	o.GenericControlPlane.Etcd.EnableWatchCache = true

	// Flush out the default admission plugins and set the ones we want bellow.
	// TODO: Generic control plane should come with a default set of plugins working out of the box.
	o.GenericControlPlane.Admission.GenericAdmission.Plugins = admission.NewPlugins()

	return o
}

// AddFlags adds flags for a specific APIServer to the specified FlagSet.
func (o *Options) AddFlags(fss *cliflag.NamedFlagSets) {
	o.GenericControlPlane.AddFlags(fss)

	etcdServers := fss.FlagSet("etcd").Lookup("etcd-servers")
	etcdServers.Usage += " By default an embedded etcd server is started."

	o.EmbeddedEtcd.AddFlags(fss.FlagSet("Embedded etcd"))

	// Add simplified S3 storage flags
	storageFS := fss.FlagSet("S3 Storage")
	storageFS.BoolVar(&o.Storage.S3Enabled, "s3-enabled", o.Storage.S3Enabled, "Enable S3-backed storage (uses Kine + Litestream internally)")
	storageFS.StringVar(&o.Storage.S3Bucket, "s3-bucket", o.Storage.S3Bucket, "S3 bucket name for state replication")
	storageFS.StringVar(&o.Storage.S3Path, "s3-path", o.Storage.S3Path, "S3 path prefix (optional)")
	storageFS.StringVar(&o.Storage.S3Region, "s3-region", o.Storage.S3Region, "S3 region (or use AWS_REGION env)")
	storageFS.StringVar(&o.Storage.S3AccessKeyID, "s3-access-key-id", o.Storage.S3AccessKeyID, "S3 access key ID (or use AWS_ACCESS_KEY_ID env)")
	storageFS.StringVar(&o.Storage.S3SecretAccessKey, "s3-secret-access-key", o.Storage.S3SecretAccessKey, "S3 secret access key (or use AWS_SECRET_ACCESS_KEY env)")
	storageFS.StringVar(&o.Storage.S3Endpoint, "s3-endpoint", o.Storage.S3Endpoint, "Custom S3 endpoint URL for MinIO/Versity (or use AWS_ENDPOINT_URL env)")

	o.AdminAuthentication.AddFlags(fss.FlagSet("GCP Standalone Authentication"))
	o.Batteries.AddFlags(fss.FlagSet("Options"))
}

// Complete fills in any fields not set that are required to have valid data.
func (o *Options) Complete() (*CompletedOptions, error) {
	// Derive Kine and Litestream configuration from simplified S3 options
	if o.Storage.S3Enabled {
		klog.Background().Info("S3 storage enabled, configuring Kine + Litestream")

		// Enable Kine
		o.Kine.Enabled = true

		// Enable and configure Litestream
		o.Litestream.Enabled = true
		o.Litestream.ReplicaURL = fmt.Sprintf("s3://%s/%s", o.Storage.S3Bucket, o.Storage.S3Path)
		o.Litestream.Region = o.Storage.S3Region
		o.Litestream.Endpoint = o.Storage.S3Endpoint
		o.Litestream.AccessKeyID = o.Storage.S3AccessKeyID
		o.Litestream.SecretAccessKey = o.Storage.S3SecretAccessKey

		klog.Background().WithValues(
			"bucket", o.Storage.S3Bucket,
			"path", o.Storage.S3Path,
			"region", o.Storage.S3Region,
		).Info("Configured S3 storage backend")
	}

	if servers := o.GenericControlPlane.Etcd.StorageConfig.Transport.ServerList; len(servers) == 1 && servers[0] == "embedded" {
		// Check if Kine is enabled (either directly or via S3)
		if o.Kine.Enabled {
			klog.Background().Info("enabling Kine storage backend")
			// Point etcd client to Kine's etcd-compatible endpoint
			o.GenericControlPlane.Etcd.StorageConfig.Transport.ServerList = []string{
				"http://" + o.Kine.ListenAddress,
			}
		} else {
			klog.Background().Info("enabling embedded etcd server")
			o.EmbeddedEtcd.Enabled = true
		}
	}

	completedBatteries := o.Batteries.Complete()

	var serviceAccountFile string
	if len(o.GenericControlPlane.Authentication.ServiceAccounts.KeyFiles) == 0 {
		// use sa.key and auto-generate if not existing
		serviceAccountFile = filepath.Join(o.Extra.RootDir, "sa.key")
		if _, err := os.Stat(serviceAccountFile); os.IsNotExist(err) {
			klog.Background().WithValues("file", serviceAccountFile).Info("generating service account key file")
			key, err := rsa.GenerateKey(cryptorand.Reader, 4096)
			if err != nil {
				return nil, fmt.Errorf("error generating service account private key: %w", err)
			}

			encoded, err := keyutil.MarshalPrivateKeyToPEM(key)
			if err != nil {
				return nil, fmt.Errorf("error converting service account private key to PEM format: %w", err)
			}
			if err := keyutil.WriteKey(serviceAccountFile, encoded); err != nil {
				return nil, fmt.Errorf("error writing service account private key file %q: %w", serviceAccountFile, err)
			}
		} else if err != nil {
			return nil, fmt.Errorf("error checking service account key file %q: %w", serviceAccountFile, err)
		}

		// set the key file to generic-controlplane server
		o.GenericControlPlane.Authentication.ServiceAccounts.KeyFiles = []string{serviceAccountFile}

		if o.GenericControlPlane.ServiceAccountSigningKeyFile == "" {
			o.GenericControlPlane.ServiceAccountSigningKeyFile = serviceAccountFile
		}
	}

	// override set of admission plugins
	completedBatteries.RegisterAllAdmissionPlugins(o.GenericControlPlane.Admission.GenericAdmission.Plugins)
	o.GenericControlPlane.Admission.GenericAdmission.DisablePlugins = sets.List[string](completedBatteries.DefaultOffAdmissionPlugins())
	o.GenericControlPlane.Admission.GenericAdmission.RecommendedPluginOrder = batteries.AllOrderedPlugins

	var err error
	if !filepath.IsAbs(o.EmbeddedEtcd.Directory) {
		o.EmbeddedEtcd.Directory, err = filepath.Abs(o.EmbeddedEtcd.Directory)
		if err != nil {
			return nil, err
		}
	}
	if !filepath.IsAbs(o.GenericControlPlane.SecureServing.ServerCert.CertDirectory) {
		o.GenericControlPlane.SecureServing.ServerCert.CertDirectory, err = filepath.Abs(o.GenericControlPlane.SecureServing.ServerCert.CertDirectory)
		if err != nil {
			return nil, err
		}
	}
	if !filepath.IsAbs(o.AdminAuthentication.ShardAdminTokenHashFilePath) {
		o.AdminAuthentication.ShardAdminTokenHashFilePath, err = filepath.Abs(o.AdminAuthentication.ShardAdminTokenHashFilePath)
		if err != nil {
			return nil, err
		}
	}
	if !filepath.IsAbs(o.AdminAuthentication.KubeConfigPath) {
		o.AdminAuthentication.KubeConfigPath, err = filepath.Abs(o.AdminAuthentication.KubeConfigPath)
		if err != nil {
			return nil, err
		}
	}

	completedGenericServerRunOptions, err := o.GenericControlPlane.Complete(nil, nil)
	if err != nil {
		return nil, err
	}

	completedEmbeddedEtcd := o.EmbeddedEtcd.Complete(o.GenericControlPlane.Etcd)

	return &CompletedOptions{
		completedOptions: &completedOptions{
			GenericControlPlane: completedGenericServerRunOptions,
			EmbeddedEtcd:        completedEmbeddedEtcd,
			Kine:                o.Kine,
			Litestream:          o.Litestream,
			AdminAuthentication: o.AdminAuthentication,
			Batteries:           completedBatteries,
			Extra:               o.Extra,
		},
	}, nil
}

// Validate validates the generic controlplane server options.
func (o *CompletedOptions) Validate() []error {
	var errs []error

	errs = append(errs, o.GenericControlPlane.Validate()...)
	errs = append(errs, o.EmbeddedEtcd.Validate()...)
	errs = append(errs, o.AdminAuthentication.Validate()...)
	errs = append(errs, o.Batteries.Validate()...)

	return errs
}
