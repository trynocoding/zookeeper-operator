package api

import (
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/certwatcher"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// Setup runs on every manager replica. Keep Console traffic off the admission
// listener and reuse the existing watches instead of issuing live API requests.
func Setup(mgr manager.Manager, addr, certDir, authDir, namespace string) error {
	if namespace == "" || authDir == "" {
		return errors.New("Console API requires --watch-namespace and --api-auth-dir")
	}
	watcher, err := certwatcher.New(filepath.Join(certDir, "tls.crt"), filepath.Join(certDir, "tls.key"))
	if err != nil {
		return err
	}
	if err := mgr.Add(watcher); err != nil {
		return err
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: watcher.GetCertificate}
	shutdown := 5 * time.Second
	err = mgr.Add(&manager.Server{
		Name:            "console-api",
		Listener:        tls.NewListener(listener, cfg),
		ShutdownTimeout: &shutdown,
		Server: &http.Server{
			Handler:           newRouter(mgr.GetCache(), namespace, func() (credentials, error) { return readCredentials(authDir) }),
			ReadHeaderTimeout: 5 * time.Second,
			ReadTimeout:       10 * time.Second,
			WriteTimeout:      15 * time.Second,
			IdleTimeout:       60 * time.Second,
			MaxHeaderBytes:    16 << 10,
		},
	})
	if err != nil {
		listener.Close()
	}
	return err
}
