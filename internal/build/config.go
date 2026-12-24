package build

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	v1alpha1 "github.com/zookeeper-operator/zookeeper-operator/api/v1alpha1"
	"github.com/zookeeper-operator/zookeeper-operator/internal/ensemble"
)

// reservedConfigKeys are owned by the operator. Users must not override them in
// spec.config.extra: doing so would let a CR break quorum, reconfiguration or probes.
var reservedConfigKeys = map[string]struct{}{
	"datadir":                       {},
	"datalogdir":                    {},
	"clientport":                    {},
	"dynamicconfigfile":             {},
	"standaloneenabled":             {},
	"reconfigenabled":               {},
	"admin.enableserver":            {},
	"admin.serverport":              {},
	"metricsprovider.classname":     {},
	"metricsprovider.httpport":      {},
	"metricsprovider.exportjvminfo": {},
	"4lw.commands.whitelist":        {},
	"ticktime":                      {},
	"initlimit":                     {},
	"synclimit":                     {},
	"maxclientcnxns":                {},
	"globaloutstandinglimit":        {},
	"snapcount":                     {},
	"preallocsize":                  {},
	"autopurge.snapretaincount":     {},
	"autopurge.purgeinterval":       {},
	"quorumlistenonallips":          {},
	"servercnxnfactory":             {},
	"secureclientport":              {},
	"portunification":               {},
	"skipacl":                       {},

	"digestauthenticationprovider.superdigest": {},
}

// RenderZooCfg returns the static zoo.cfg. The membership lives in
// /data/zoo.cfg.dynamic and is owned by ZooKeeper after bootstrap.
func RenderZooCfg(c *v1alpha1.ZookeeperCluster) (string, error) {
	cfg := c.Spec.Config
	purgeInterval, err := purgeIntervalHours(cfg.Autopurge.PurgeInterval)
	if err != nil {
		return "", err
	}

	var b strings.Builder
	b.Grow(640)
	line := func(key, value string) {
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(value)
		b.WriteByte('\n')
	}
	number := func(key string, value int64) {
		var buf [20]byte
		b.WriteString(key)
		b.WriteByte('=')
		b.Write(strconv.AppendInt(buf[:0], value, 10))
		b.WriteByte('\n')
	}

	number("tickTime", int64(cfg.TickTime))
	number("initLimit", int64(cfg.InitLimit))
	number("syncLimit", int64(cfg.SyncLimit))
	line("dataDir", "/data")
	if c.Spec.Storage.TransactionLog != nil {
		line("dataLogDir", "/datalog")
	}
	number("clientPort", int64(v1alpha1.DefaultClientPort))
	if c.Spec.ClientTLS != nil {
		// ZooKeeper 3.8+ requires a client address in incremental reconfig
		// entries. Keep that plaintext listener on loopback, never in a Service.
		line("clientPortAddress", loopbackClientHost)
		number("secureClientPort", int64(v1alpha1.SecureClientPort))
		line("serverCnxnFactory", "org.apache.zookeeper.server.NettyServerCnxnFactory")
		line("client.portUnification", "false")
		line("ssl.clientAuth", "none")
		line("ssl.keyStore.location", clientTLSRuntimeDir+"/server.pem")
		line("ssl.keyStore.type", "PEM")
	}
	number("maxClientCnxns", int64(cfg.MaxClientCnxnsValue()))
	number("globalOutstandingLimit", int64(cfg.GlobalOutstandingLimit))
	number("snapCount", cfg.SnapCount)
	number("preAllocSize", int64(cfg.PreAllocSize))
	number("autopurge.snapRetainCount", int64(cfg.Autopurge.SnapRetainCount))
	number("autopurge.purgeInterval", int64(purgeInterval))
	line("admin.enableServer", strconv.FormatBool(cfg.AdminServer.IsEnabled()))
	number("admin.serverPort", int64(cfg.AdminServer.Port))
	if cfg.Metrics.IsEnabled() {
		line("metricsProvider.className", "org.apache.zookeeper.metrics.prometheus.PrometheusMetricsProvider")
		number("metricsProvider.httpPort", int64(cfg.Metrics.Port))
		line("metricsProvider.exportJvmInfo", "true")
	}
	whitelist := cfg.FourLetterWordWhitelist
	if len(whitelist) == 0 {
		whitelist = []string{"ruok", "srvr", "mntr"}
	}
	for _, command := range whitelist {
		if !validFourLetterCommand(command) {
			return "", fmt.Errorf("4lw.commands.whitelist entry %q is not a lowercase 4lw command name", command)
		}
	}
	if !cfg.AdminServer.IsEnabled() {
		// With the AdminServer disabled, health and role detection use 4lw.
		if !slices.Contains(whitelist, "ruok") || !slices.Contains(whitelist, "srvr") {
			return "", fmt.Errorf("4lw.commands.whitelist must contain ruok and srvr when adminServer.enabled is false")
		}
	}
	line("4lw.commands.whitelist", strings.Join(whitelist, ","))
	line("dynamicConfigFile", "/data/zoo.cfg.dynamic")
	line("reconfigEnabled", "true")
	line("standaloneEnabled", "false")
	if c.Spec.ClientAuth != nil {
		line("authProvider.1", "org.apache.zookeeper.server.auth.SASLAuthenticationProvider")
		line("sessionRequireClientSASLAuth", "true")
		// ZooKeeper 3.9+ defaults to FIPS compatibility mode, which disables DIGEST-MD5.
		line("fips-mode", "false")
	}

	keys := make([]string, 0, len(cfg.Extra))
	for key := range cfg.Extra {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		if !validExtraKey(key) || strings.ContainsAny(cfg.Extra[key], "\r\n\\") {
			return "", fmt.Errorf("config.extra key %q or its value contains unsupported properties syntax", key)
		}
		lower := strings.ToLower(key)
		_, reserved := reservedConfigKeys[lower]
		if reserved || operatorOwnedConfigKey(lower) || strings.HasPrefix(lower, "server.") ||
			strings.HasPrefix(lower, "group.") || strings.HasPrefix(lower, "weight.") {
			return "", fmt.Errorf("config.extra key %q is reserved by the operator", key)
		}
		line(key, cfg.Extra[key])
	}
	return b.String(), nil
}

// validExtraKey rejects syntax that java.util.Properties cannot represent as one
// key, and every character up to U+0020. ZooKeeper keeps such a character in the
// key when it loads zoo.cfg, then strips it with String.trim() before turning an
// unknown key into a system property: "superUser\v" passes the reserved-key
// checks below as a distinct key but still becomes zookeeper.superUser.
func validExtraKey(key string) bool {
	return key != "" && !strings.ContainsAny(key, "=:#!\\") &&
		strings.IndexFunc(key, func(r rune) bool { return r <= ' ' }) < 0
}

// validFourLetterCommand keeps user-supplied whitelist entries from adding
// whitespace, commas or newlines to the rendered 4lw.commands.whitelist line.
func validFourLetterCommand(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < 'a' || r > 'z' {
			return false
		}
	}
	return true
}

// operatorOwnedConfigKey matches durability, listener, TLS and AdminServer properties owned
// by the operator. Overriding them in config.extra or JVM flags can break
// probes, member observation or quorum.
func operatorOwnedConfigKey(lower string) bool {
	switch lower {
	case "forcesync", "clientport", "clientportaddress", "secureclientport", "secureclientportaddress",
		"servercnxnfactory", "client.portunification", "portunification",
		"sslquorum", "sslquorumreloadcertfiles", "sessionrequireclientsaslauth", "requireclientauthscheme",
		"allowsaslfailedclients", "superuser", "fips-mode", "enforce.auth.enabled", "enforce.auth.schemes":
		return true
	}
	return strings.HasPrefix(lower, "ssl.") || strings.HasPrefix(lower, "admin.") ||
		strings.HasPrefix(lower, "authprovider.") || strings.HasPrefix(lower, "sasl.") ||
		strings.HasPrefix(lower, "superuser.")
}

// ValidateJVMOptions rejects options that would override operator-managed
// properties such as the superuser digest, ACL enforcement, listeners and TLS.
//
// Each element must be a single JVM argument. zkServer.sh expands the joined
// SERVER_JVMFLAGS value unquoted, so whitespace inside an element would be
// re-split by the shell and could smuggle a protected -D option past the
// prefix checks below.
func ValidateJVMOptions(options []string) error {
	for i, option := range options {
		if strings.IndexFunc(option, unicode.IsSpace) >= 0 {
			return fmt.Errorf("jvm.extraOptions[%d] must not contain whitespace", i)
		}
		property, _, _ := strings.Cut(strings.ToLower(option), "=")
		if property == "-djava.security.auth.login.config" {
			return fmt.Errorf("jvm.extraOptions[%d] must not override the operator-managed JAAS configuration", i)
		}
		if key, ok := strings.CutPrefix(property, "-dzookeeper."); ok &&
			(key == "skipacl" || key == "digestauthenticationprovider.superdigest" || operatorOwnedConfigKey(key)) {
			return fmt.Errorf("jvm.extraOptions[%d] must not override operator-managed properties", i)
		}
	}
	return nil
}

func purgeIntervalHours(value string) (int, error) {
	if value == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(value)
	if err != nil {
		return 0, fmt.Errorf("config.autopurge.purgeInterval %q is not a duration: %w", value, err)
	}
	if d < 0 {
		return 0, fmt.Errorf("config.autopurge.purgeInterval must not be negative")
	}
	if d%time.Hour != 0 {
		return 0, fmt.Errorf("config.autopurge.purgeInterval %q must be a whole number of hours", value)
	}
	return int(d / time.Hour), nil
}

// RenderLogback returns the logback.xml used by ZooKeeper 3.7+.
func RenderLogback(level, format string) string {
	if level == "" {
		level = "INFO"
	}
	pattern := `%d{ISO8601} [myid:%X{myid}] %-5level [%thread] %logger{36} - %msg%n`
	if format == "json" {
		// logback-classic in the official image has no JSON encoder. This pattern is a
		// deliberately small, dependency-free approximation; structured logging with
		// proper field escaping is tracked for the observability milestone.
		pattern = `{"ts":"%d{ISO8601}","level":"%level","logger":"%logger{36}","msg":"%msg"}%n`
	}
	return fmt.Sprintf(`<configuration>
  <appender name="CONSOLE" class="ch.qos.logback.core.ConsoleAppender">
    <encoder>
      <pattern>%s</pattern>
    </encoder>
  </appender>
  <root level="%s">
    <appender-ref ref="CONSOLE"/>
  </root>
</configuration>
`, pattern, level)
}

// RenderDynamicSeed renders the initial /data/zoo.cfg.dynamic content. It is only
// written when the PVC does not already contain a dynamic config; after that ZooKeeper
// owns the file.
func RenderDynamicSeed(members []ensemble.Member) string {
	return renderSortedSeed(sortedMembers(members))
}

// sortedMembers borrows ordered input for read-only use.
func sortedMembers(members []ensemble.Member) []ensemble.Member {
	byID := func(a, b ensemble.Member) int { return cmp.Compare(a.ID, b.ID) }
	if slices.IsSortedFunc(members, byID) {
		return members
	}
	sorted := slices.Clone(members)
	slices.SortFunc(sorted, byID)
	return sorted
}

func renderSortedSeed(sorted []ensemble.Member) string {
	var b strings.Builder
	for _, member := range sorted {
		b.WriteString(member.ServerLine())
		b.WriteByte('\n')
	}
	return b.String()
}

// ConfigHash returns a short, stable hash of the static config files. The dynamic seed
// is intentionally excluded: scaling changes the seed but must not roll the ensemble.
func ConfigHash(zooCfg, logback string) string {
	sum := sha256.Sum256([]byte(zooCfg + "\x00" + logback))
	return hex.EncodeToString(sum[:8])
}

// RenderPodNameFQDN returns the stable per-pod DNS name.
func RenderPodNameFQDN(clusterName, namespace, clusterDomain string, ordinal int32) string {
	return fmt.Sprintf("%s-%d.%s-headless.%s.svc.%s",
		clusterName, ordinal, clusterName, namespace, clusterDomain)
}

// SeedMembers builds the initial member list for a brand-new cluster.
func SeedMembers(c *v1alpha1.ZookeeperCluster, clusterDomain string) []ensemble.Member {
	members := make([]ensemble.Member, 0, c.Spec.Replicas)
	for id := int32(1); id <= c.Spec.Replicas; id++ {
		members = append(members, EnsembleMember(c, clusterDomain, id))
	}
	return members
}

// EnsembleMember describes the addresses written into dynamic membership, not
// the client-facing Service endpoint.
func EnsembleMember(c *v1alpha1.ZookeeperCluster, clusterDomain string, id int32) ensemble.Member {
	member := ensemble.Member{
		ID:           id,
		Host:         RenderPodNameFQDN(c.Name, c.Namespace, clusterDomain, id-1),
		Role:         "participant",
		QuorumPort:   v1alpha1.DefaultQuorumPort,
		ElectionPort: v1alpha1.DefaultElectionPort,
		ClientPort:   v1alpha1.DefaultClientPort,
	}
	if c.Spec.ClientTLS != nil {
		member.ClientHost = loopbackClientHost
	}
	return member
}

// SeedFromConfig converts the live ensemble config into a seed.
func SeedFromConfig(cfg *ensemble.Config) []ensemble.Member {
	if cfg == nil {
		return nil
	}
	return append([]ensemble.Member(nil), cfg.Members...)
}

// FormatProgress renders "done/total".
func FormatProgress(done, total int) string {
	return strconv.Itoa(done) + "/" + strconv.Itoa(total)
}
