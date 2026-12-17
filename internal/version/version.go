// Package version carries the build version, set at link time:
//
//	go build -ldflags "-X gputelemetry/internal/version.Version=1.2.3"
//
// (the Makefile and Dockerfiles do this from the VERSION file).
package version

// Version is the release version; "dev" for untagged local builds.
var Version = "dev"
