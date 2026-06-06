package pusher

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"testing"
)

// expectedSig recomputes the Pusher signature for assertions.
func expectedSig(secret, stringToSign string) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(stringToSign))
	return hex.EncodeToString(mac.Sum(nil))
}

func TestAuthorizerFuncStub(t *testing.T) {
	var gotSocket, gotChannel string
	auth := AuthorizerFunc(func(socketID, channelName string) (string, string, error) {
		gotSocket, gotChannel = socketID, channelName
		return "APP_KEY:fakesig", "", nil
	})

	token, cd, err := auth.Authorize("1.2", "private-x")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if token != "APP_KEY:fakesig" || cd != "" {
		t.Fatalf("token=%q channelData=%q", token, cd)
	}
	if gotSocket != "1.2" || gotChannel != "private-x" {
		t.Fatalf("func got socket=%q channel=%q", gotSocket, gotChannel)
	}
}

func TestSecretAuthorizerPrivate(t *testing.T) {
	a := &SecretAuthorizer{Key: "appkey", Secret: "s3cr3t"}

	token, cd, err := a.Authorize("123.456", "private-room")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}
	if cd != "" {
		t.Errorf("private channel_data should be empty, got %q", cd)
	}
	want := "appkey:" + expectedSig("s3cr3t", "123.456:private-room")
	if token != want {
		t.Errorf("auth = %q, want %q", token, want)
	}
}

func TestSecretAuthorizerPresenceDefault(t *testing.T) {
	a := &SecretAuthorizer{Key: "appkey", Secret: "s3cr3t"}

	token, cd, err := a.Authorize("123.456", "presence-lobby")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}

	// Default presence data uses the socket id as user_id.
	var member PresenceMemberData
	if err := json.Unmarshal([]byte(cd), &member); err != nil {
		t.Fatalf("channel_data invalid: %q: %v", cd, err)
	}
	if member.UserID != "123.456" {
		t.Errorf("user_id = %q, want 123.456", member.UserID)
	}

	want := "appkey:" + expectedSig("s3cr3t", "123.456:presence-lobby:"+cd)
	if token != want {
		t.Errorf("auth = %q, want %q", token, want)
	}
}

func TestSecretAuthorizerPresenceCustom(t *testing.T) {
	a := &SecretAuthorizer{
		Key:    "appkey",
		Secret: "s3cr3t",
		Presence: func(channel string) (PresenceMemberData, error) {
			return PresenceMemberData{
				UserID:   "42",
				UserInfo: map[string]string{"name": "Ada"},
			}, nil
		},
	}

	token, cd, err := a.Authorize("9.9", "presence-room.1")
	if err != nil {
		t.Fatalf("Authorize: %v", err)
	}

	var member PresenceMemberData
	if err := json.Unmarshal([]byte(cd), &member); err != nil {
		t.Fatalf("channel_data invalid: %q: %v", cd, err)
	}
	if member.UserID != "42" {
		t.Errorf("user_id = %q, want 42", member.UserID)
	}
	info, _ := member.UserInfo.(map[string]interface{})
	if info["name"] != "Ada" {
		t.Errorf("user_info.name = %v, want Ada", info["name"])
	}

	want := "appkey:" + expectedSig("s3cr3t", "9.9:presence-room.1:"+cd)
	if token != want {
		t.Errorf("auth = %q, want %q", token, want)
	}
}

func TestSecretAuthorizerRequiresKeyAndSecret(t *testing.T) {
	a := &SecretAuthorizer{Key: "appkey"} // missing secret
	if _, _, err := a.Authorize("1.1", "private-x"); err == nil {
		t.Fatal("expected error when secret is missing")
	}
}
