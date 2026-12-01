// Package version holds build-time metadata injected with -ldflags.
package version

var (
	// Version is the operator version.
	Version = "dev"
	// GitSHA is the git commit the binary was built from.
	GitSHA = "unknown"
	// BuildDate is the build timestamp.
	BuildDate = "unknown"
)
