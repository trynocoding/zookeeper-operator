package build

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

const (
	// JAASAdminUser is the operator-owned account; it must not appear in a business Secret.
	JAASAdminUser = "super"
	// JAASConfigKey is the file in the generated Secret mounted in the server container.
	JAASConfigKey = "jaas.conf"
	// JAASUsersSecretType distinguishes explicit business account sets from unrelated Secrets.
	JAASUsersSecretType corev1.SecretType = "zookeeper.operator.io/jaas-users"
	// JAASAdminHashAnnotation pins the randomly generated operator credential.
	JAASAdminHashAnnotation = "zookeeper.operator.io/jaas-admin-hash"
	jaasVolume              = "client-auth"
	jaasDir                 = "/client-auth"
)

// RenderServerJAAS generates the JAAS Server section. Accept printable ASCII
// passwords and quote any quote or backslash for Java's JAAS parser.
func RenderServerJAAS(users map[string][]byte, adminPassword string) (string, error) {
	if len(users) == 0 || len(users) > 1000 {
		return "", fmt.Errorf("expected 1 to 1000 business accounts")
	}
	if !validJAASPassword(adminPassword) {
		return "", fmt.Errorf("invalid operator SASL password")
	}
	var names []string
	for user := range users {
		names = append(names, user)
	}
	slices.Sort(names)
	var b strings.Builder
	b.WriteString("Server {\n  org.apache.zookeeper.server.auth.DigestLoginModule required\n")
	fmt.Fprintf(&b, "  user_%s=%s\n", JAASAdminUser, strconv.Quote(adminPassword))
	for _, user := range names {
		if user == JAASAdminUser || user == "" || len(user) > 64 || strings.ContainsFunc(user, func(r rune) bool {
			return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
		}) {
			return "", fmt.Errorf("invalid or reserved SASL username %q", user)
		}
		if password := string(users[user]); validJAASPassword(password) && password != adminPassword {
			fmt.Fprintf(&b, "  user_%s=%s\n", user, strconv.Quote(password))
		} else {
			return "", fmt.Errorf("invalid password for SASL username %q", user)
		}
	}
	b.WriteString("  ;\n};\n")
	return b.String(), nil
}

func validJAASPassword(password string) bool {
	// Java's JAAS parser performs property expansion inside quoted values.
	return len(password) != 0 && len(password) <= 256 && !strings.Contains(password, "${") && !strings.ContainsFunc(password, func(r rune) bool {
		return r < ' ' || r > '~'
	})
}

func configureClientAuth(secretName string, server *corev1.Container) corev1.Volume {
	server.VolumeMounts = append(server.VolumeMounts, corev1.VolumeMount{
		Name: jaasVolume, MountPath: jaasDir, ReadOnly: true,
	})
	return corev1.Volume{
		Name: jaasVolume,
		VolumeSource: corev1.VolumeSource{Secret: &corev1.SecretVolumeSource{
			SecretName: secretName, DefaultMode: ptr(int32(0o440)),
			Items: []corev1.KeyToPath{{Key: JAASConfigKey, Path: JAASConfigKey}},
		}},
	}
}
