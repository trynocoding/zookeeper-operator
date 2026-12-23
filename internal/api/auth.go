package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/gin-gonic/gin"
)

type credentials struct{ username, password string }

func validField(s string) bool {
	if s == "" || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

// Kubernetes switches projected files together. Check that the username
// still points to the same file after reading both keys across a rotation.
func readCredentials(dir string) (credentials, error) {
	path := filepath.Join(dir, "username")
	before, err := os.Stat(path)
	if err != nil {
		return credentials{}, err
	}
	user, err := os.ReadFile(path)
	if err != nil {
		return credentials{}, err
	}
	pass, err := os.ReadFile(filepath.Join(dir, "password"))
	if err != nil {
		return credentials{}, err
	}
	after, err := os.Stat(path)
	if err != nil || !os.SameFile(before, after) {
		return credentials{}, errors.New("credential volume changed")
	}
	return credentials{string(user), string(pass)}, nil
}

func matches(got, want string) int {
	a, b := sha256.Sum256([]byte(got)), sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(a[:], b[:])
}

func basicAuth(load func() (credentials, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		expected, err := load()
		if err != nil || !validField(expected.username) || strings.Contains(expected.username, ":") || !validField(expected.password) {
			fail(c, http.StatusServiceUnavailable, "authentication unavailable")
			return
		}
		user, pass, ok := c.Request.BasicAuth()
		match := matches(user, expected.username) & matches(pass, expected.password)
		if !ok || len(c.Request.Header.Values("Authorization")) != 1 || match != 1 {
			c.Header("WWW-Authenticate", `Basic realm="zookeeper-operator", charset="UTF-8"`)
			fail(c, http.StatusUnauthorized, "invalid or missing basic authentication")
		}
	}
}
