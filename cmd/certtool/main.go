package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/zookeeper-operator/zookeeper-operator/internal/version"
	"github.com/zookeeper-operator/zookeeper-operator/internal/webhookcert"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "certtool: %v\n", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	if len(args) == 1 && args[0] == "version" {
		fmt.Printf("certtool %s (%s, %s)\n", version.Version, version.GitSHA, version.BuildDate)
		return nil
	}
	if len(args) == 0 || (args[0] != "bootstrap" && args[0] != "inject-ca" && args[0] != "renew" && args[0] != "new-root") {
		return errors.New("usage: certtool {bootstrap|inject-ca|renew|new-root|version}")
	}
	mode := args[0]
	o := webhookcert.Options{Policy: webhookcert.DefaultPolicy()}
	var outputDir string
	fs := flag.NewFlagSet(mode, flag.ContinueOnError)
	fs.StringVar(&o.Namespace, "namespace", webhookcert.DefaultNamespace, "Webhook Service and Secrets namespace.")
	fs.StringVar(&o.Service, "service", webhookcert.DefaultService, "Webhook Service name.")
	fs.StringVar(&o.ServingSecret, "serving-secret", webhookcert.DefaultServingSecret, "TLS Secret name.")
	fs.StringVar(&o.SigningSecret, "signing-secret", "", "Signing Secret name (default: serving Secret name + -ca).")
	fs.StringVar(&o.Configuration, "configuration", webhookcert.DefaultConfiguration, "ValidatingWebhookConfiguration name.")
	fs.StringVar(&o.Webhook, "webhook", webhookcert.DefaultWebhook, "Webhook entry name.")
	fs.StringVar(&o.Release, "release", "", "Expected Helm release name, in --namespace.")
	if mode == "inject-ca" {
		fs.StringVar(&o.CAFile, "ca-file", "", "Read the public CA from this file instead of the serving Secret API.")
	} else {
		fs.IntVar(&o.Policy.CAValidityDays, "ca-validity-days", o.Policy.CAValidityDays, "New signing CA lifetime in days; never rewrites an existing CA.")
		fs.IntVar(&o.Policy.ServingValidityDays, "serving-validity-days", o.Policy.ServingValidityDays, "New serving certificate lifetime in days.")
		fs.IntVar(&o.Policy.RenewBeforeDays, "renew-before-days", o.Policy.RenewBeforeDays, "Renew when the remaining serving certificate lifetime is at or below this many days.")
	}
	if mode == "renew" {
		fs.BoolVar(&o.Force, "force", false, "Reissue a healthy serving certificate under the same CA.")
	}
	if mode == "new-root" {
		fs.StringVar(&outputDir, "out-dir", "", "New private directory for replacement PKI; no cluster writes.")
	}
	if err := fs.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if fs.NArg() != 0 {
		return fmt.Errorf("unexpected arguments: %v", fs.Args())
	}
	if o.SigningSecret == "" {
		o.SigningSecret = o.ServingSecret + "-ca"
	}
	if err := o.Validate(); err != nil {
		return err
	}
	if mode != "inject-ca" {
		if err := o.Policy.Validate(); err != nil {
			return err
		}
	}
	if mode == "new-root" {
		if outputDir == "" {
			return errors.New("new-root requires --out-dir")
		}
		return writeRoot(o, outputDir)
	}
	config, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(clientcmd.NewDefaultClientConfigLoadingRules(), &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		return err
	}
	config.Timeout = 20 * time.Second
	cli, err := kubernetes.NewForConfig(config)
	if err != nil {
		return err
	}
	if mode == "inject-ca" {
		return o.Inject(ctx, cli, time.Now())
	}
	return o.Ensure(ctx, cli, time.Now(), mode == "renew")
}

func writeRoot(o webhookcert.Options, dir string) error {
	material, err := o.NewRootMaterial(time.Now())
	if err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0o700); err != nil {
		return err
	}
	for name, data := range material {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
			return errors.Join(err, os.RemoveAll(dir))
		}
	}
	return nil
}
