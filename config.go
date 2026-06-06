package pusher

import (
	"encoding/base64"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
)

// Environment variable names recognised by LoadConfig / NewFromEnv.
const (
	EnvAppKey               = "PUSHER_APP_KEY"
	EnvCluster              = "PUSHER_CLUSTER"
	EnvHost                 = "PUSHER_HOST"
	EnvSecure               = "PUSHER_SECURE"
	EnvPort                 = "PUSHER_PORT"
	EnvDialTimeout          = "PUSHER_DIAL_TIMEOUT"
	EnvActivityTimeout      = "PUSHER_ACTIVITY_TIMEOUT"
	EnvPongTimeout          = "PUSHER_PONG_TIMEOUT"
	EnvAutoReconnect        = "PUSHER_AUTO_RECONNECT"
	EnvMaxReconnectAttempts = "PUSHER_MAX_RECONNECT_ATTEMPTS"
	EnvReconnectInterval    = "PUSHER_RECONNECT_INTERVAL"
	EnvAuthEndpoint         = "PUSHER_AUTH_ENDPOINT"
	EnvSecret               = "PUSHER_SECRET"
	EnvClientName           = "PUSHER_CLIENT_NAME"
	EnvClientVersion        = "PUSHER_CLIENT_VERSION"
	EnvEncryptionMasterKey  = "PUSHER_ENCRYPTION_MASTER_KEY"
	EnvDebug                = "PUSHER_DEBUG"
)

// LoadEnv loads environment variables from the given .env file paths into the
// process environment. When no path is supplied it loads a file named ".env"
// from the current working directory if present.
//
// Existing environment variables are NOT overwritten, mirroring the standard
// dotenv behaviour. A missing default ".env" file is not treated as an error.
func LoadEnv(paths ...string) error {
	if len(paths) == 0 {
		if _, err := os.Stat(".env"); err != nil {
			// No default .env file: nothing to load, not an error.
			return nil
		}
		return godotenv.Load()
	}
	return godotenv.Load(paths...)
}

// LoadConfig reads Pusher configuration from environment variables and returns
// the application key together with the populated Options.
//
// Pass one or more .env file paths to load them first; pass none to read from
// the current process environment (optionally pre-populated via LoadEnv). When
// a path is given but the application key is missing, an error is returned.
//
//	key, opts, err := pusher.LoadConfig(".env")
//	client := pusher.New(key, opts)
func LoadConfig(envPaths ...string) (key string, opts Options, err error) {
	if len(envPaths) > 0 {
		if err = godotenv.Load(envPaths...); err != nil {
			return "", Options{}, fmt.Errorf("pusher: loading env files: %w", err)
		}
	}

	key = os.Getenv(EnvAppKey)
	if key == "" {
		return "", Options{}, fmt.Errorf("pusher: %s is required", EnvAppKey)
	}

	opts = Options{
		Cluster:       os.Getenv(EnvCluster),
		Host:          os.Getenv(EnvHost),
		Secure:        true,
		ClientName:    os.Getenv(EnvClientName),
		ClientVersion: os.Getenv(EnvClientVersion),
	}

	if opts.DialTimeout, err = envDuration(EnvDialTimeout); err != nil {
		return "", Options{}, err
	}
	if opts.ActivityTimeout, err = envDuration(EnvActivityTimeout); err != nil {
		return "", Options{}, err
	}
	if opts.PongTimeout, err = envDuration(EnvPongTimeout); err != nil {
		return "", Options{}, err
	}
	if opts.ReconnectInterval, err = envDuration(EnvReconnectInterval); err != nil {
		return "", Options{}, err
	}

	if v, ok := os.LookupEnv(EnvAutoReconnect); ok {
		b, perr := strconv.ParseBool(strings.TrimSpace(v))
		if perr != nil {
			return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvAutoReconnect, perr)
		}
		opts.AutoReconnect = b
	}

	if v, ok := os.LookupEnv(EnvMaxReconnectAttempts); ok && strings.TrimSpace(v) != "" {
		n, perr := strconv.Atoi(strings.TrimSpace(v))
		if perr != nil {
			return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvMaxReconnectAttempts, perr)
		}
		opts.MaxReconnectAttempts = n
	}

	if v, ok := os.LookupEnv(EnvPort); ok && strings.TrimSpace(v) != "" {
		n, perr := strconv.Atoi(strings.TrimSpace(v))
		if perr != nil {
			return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvPort, perr)
		}
		opts.Port = n
	}

	if v, ok := os.LookupEnv(EnvDebug); ok {
		b, perr := strconv.ParseBool(strings.TrimSpace(v))
		if perr != nil {
			return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvDebug, perr)
		}
		opts.Debug = b
	}

	if v, ok := os.LookupEnv(EnvSecure); ok {
		b, perr := strconv.ParseBool(strings.TrimSpace(v))
		if perr != nil {
			return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvSecure, perr)
		}
		opts.Secure = b
	}

	if v, ok := os.LookupEnv(EnvEncryptionMasterKey); ok {
		if v != "" {
			masterEncryptionKey, perr := DecodeMasterKey(v)
			if perr != nil {
				return "", Options{}, fmt.Errorf("pusher: invalid %s: %w", EnvEncryptionMasterKey, perr)
			}
			opts.EncryptionMasterKey = masterEncryptionKey
		}
	}

	if endpoint := os.Getenv(EnvAuthEndpoint); endpoint != "" {
		opts.Auth = &EndpointAuthorizer{Endpoint: endpoint}
	} else if secret := os.Getenv(EnvSecret); secret != "" {
		if opts.EncryptionMasterKey != nil {
			opts.Auth = &SecretAuthorizer{Key: key, Secret: secret, EncryptionMasterKey: opts.EncryptionMasterKey}
		} else {
			opts.Auth = &SecretAuthorizer{Key: key, Secret: secret}
		}
	}
	return
}

// NewFromEnv returns a ready-to-use Client from the configs loaded from the environment.
func NewFromEnv(envPaths ...string) (*Client, error) {
	key, opts, err := LoadConfig(envPaths...)
	if err != nil {
		return nil, err
	}
	return New(key, opts), nil
}

func envDuration(name string) (time.Duration, error) {
	v, ok := os.LookupEnv(name)
	if !ok || strings.TrimSpace(v) == "" {
		return 0, nil
	}
	d, err := time.ParseDuration(strings.TrimSpace(v))
	if err != nil {
		return 0, fmt.Errorf("pusher: invalid %s: %w", name, err)
	}
	return d, nil
}

// DecodeMasterKey decodes a 32-byte encryption master key from a base64 string.
// It tolerates a "base64:" prefix (Laravel-style) and accepts both standard and
// URL base64 alphabets, with or without padding.
func DecodeMasterKey(s string) ([]byte, error) {
	s = strings.TrimPrefix(s, "base64:")
	var (
		key []byte
		err error
	)
	for _, enc := range []*base64.Encoding{
		base64.StdEncoding, base64.RawStdEncoding,
		base64.URLEncoding, base64.RawURLEncoding,
	} {
		if key, err = enc.DecodeString(s); err == nil {
			break
		}
	}
	if err != nil {
		return nil, fmt.Errorf("not valid base64: %w", err)
	}
	if len(key) != 32 {
		return nil, fmt.Errorf("decoded key must be 32 bytes, got %d", len(key))
	}
	return key, nil
}
