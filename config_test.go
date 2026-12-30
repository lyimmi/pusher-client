package pusher

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// clearPusherEnv removes all PUSHER_* variables so tests start from a clean
// slate and restores them on cleanup.
func clearPusherEnv(t *testing.T) {
	t.Helper()
	vars := []string{
		EnvAppKey, EnvCluster, EnvHost, EnvSecure, EnvPort,
		EnvActivityTimeout, EnvPongTimeout, EnvAutoReconnect,
		EnvMaxReconnectAttempts, EnvReconnectInterval, EnvAuthEndpoint,
		EnvSecret, EnvClientName, EnvClientVersion, EnvDebug,
	}
	for _, v := range vars {
		orig, ok := os.LookupEnv(v)
		_ = os.Unsetenv(v)
		if ok {
			v := v
			orig := orig
			t.Cleanup(func() { _ = os.Setenv(v, orig) })
		} else {
			v := v
			t.Cleanup(func() { _ = os.Unsetenv(v) })
		}
	}
}

func TestLoadConfigFromEnvFile(t *testing.T) {
	clearPusherEnv(t)

	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env-test")
	contents := `PUSHER_APP_KEY=abc123
PUSHER_CLUSTER=eu
PUSHER_SECURE=false
PUSHER_PORT=6001
PUSHER_ACTIVITY_TIMEOUT=45s
PUSHER_AUTO_RECONNECT=true
PUSHER_MAX_RECONNECT_ATTEMPTS=5
PUSHER_RECONNECT_INTERVAL=2s
PUSHER_AUTH_ENDPOINT=https://example.com/pusher/auth
`
	if err := os.WriteFile(envPath, []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}

	key, opts, err := LoadConfig(envPath)
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}

	if key != "abc123" {
		t.Errorf("key = %q, want abc123", key)
	}
	if opts.Cluster != "eu" {
		t.Errorf("cluster = %q, want eu", opts.Cluster)
	}
	if !opts.Insecure {
		t.Error("Insecure = false, want true")
	}
	if opts.Port != 6001 {
		t.Errorf("port = %d, want 6001", opts.Port)
	}
	if opts.ActivityTimeout != 45*time.Second {
		t.Errorf("activity timeout = %v, want 45s", opts.ActivityTimeout)
	}
	if !opts.AutoReconnect {
		t.Error("AutoReconnect = false, want true")
	}
	if opts.MaxReconnectAttempts != 5 {
		t.Errorf("max reconnect = %d, want 5", opts.MaxReconnectAttempts)
	}
	if opts.ReconnectInterval != 2*time.Second {
		t.Errorf("reconnect interval = %v, want 2s", opts.ReconnectInterval)
	}
	auth, ok := opts.Auth.(*EndpointAuthorizer)
	if !ok {
		t.Fatalf("Auth = %T, want *EndpointAuthorizer", opts.Auth)
	}
	if auth.Endpoint != "https://example.com/pusher/auth" {
		t.Errorf("auth endpoint = %q", auth.Endpoint)
	}
}

func TestLoadConfigSecretAuthorizer(t *testing.T) {
	clearPusherEnv(t)
	os.Setenv(EnvAppKey, "appkey")
	os.Setenv(EnvSecret, "s3cr3t")

	key, opts, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	sa, ok := opts.Auth.(*SecretAuthorizer)
	if !ok {
		t.Fatalf("Auth = %T, want *SecretAuthorizer", opts.Auth)
	}
	if sa.Key != key || sa.Secret != "s3cr3t" {
		t.Errorf("SecretAuthorizer = %+v", sa)
	}
}

func TestLoadConfigEndpointBeatsSecret(t *testing.T) {
	clearPusherEnv(t)
	os.Setenv(EnvAppKey, "appkey")
	os.Setenv(EnvSecret, "s3cr3t")
	os.Setenv(EnvAuthEndpoint, "https://example.com/auth")

	_, opts, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if _, ok := opts.Auth.(*EndpointAuthorizer); !ok {
		t.Fatalf("Auth = %T, want *EndpointAuthorizer (endpoint should win)", opts.Auth)
	}
}

func TestLoadConfigMissingKey(t *testing.T) {
	clearPusherEnv(t)
	if _, _, err := LoadConfig(); err == nil {
		t.Fatal("expected error when PUSHER_APP_KEY is unset")
	}
}

func TestLoadConfigFromProcessEnv(t *testing.T) {
	clearPusherEnv(t)
	os.Setenv(EnvAppKey, "key-from-env")
	os.Setenv(EnvCluster, "ap1")

	key, opts, err := LoadConfig()
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if key != "key-from-env" {
		t.Errorf("key = %q", key)
	}
	if opts.Cluster != "ap1" {
		t.Errorf("cluster = %q", opts.Cluster)
	}
	if opts.Insecure {
		t.Error("Insecure should default to false")
	}
}

func TestLoadConfigInvalidValues(t *testing.T) {
	clearPusherEnv(t)
	os.Setenv(EnvAppKey, "k")
	os.Setenv(EnvPort, "not-a-number")
	if _, _, err := LoadConfig(); err == nil {
		t.Fatal("expected error for invalid PUSHER_PORT")
	}
}

func TestNewFromEnv(t *testing.T) {
	clearPusherEnv(t)
	os.Setenv(EnvAppKey, "k")
	os.Setenv(EnvCluster, "eu")

	client, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv: %v", err)
	}
	if client == nil {
		t.Fatal("client is nil")
	}
	if client.State() != StateInitialized {
		t.Errorf("state = %v, want initialized", client.State())
	}
}

func TestLoadEnvNoDefaultFile(t *testing.T) {
	clearPusherEnv(t)
	// Run from a temp dir with no .env file present.
	dir := t.TempDir()
	cwd, _ := os.Getwd()
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(cwd) })

	if err := LoadEnv(); err != nil {
		t.Fatalf("LoadEnv with no .env should not error, got %v", err)
	}
}
