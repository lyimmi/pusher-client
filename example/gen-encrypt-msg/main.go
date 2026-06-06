package main

import (
	"crypto/sha256"
	"flag"
	"fmt"
	"log"

	pusher "github.com/lyimmi/pusher-client"
)

func main() {
	encryptionMasterKey := flag.String("encryption-key", "", "The encryption master key used to generate an encrypted message")
	message := flag.String("message", "", "A message to be encrypted")
	channel := flag.String("channel", "", "The channel name")
	envFile := flag.String("env", ".env", "path to a .env file with PUSHER_* config")
	flag.Parse()

	if *message == "" {
		log.Fatalf("provide a message to be encrypted")
	}
	if *channel == "" {
		log.Fatalf("provide a channel name for the encryption")
	}

	_, opts, err := pusher.LoadConfig(*envFile)
	if err != nil {
		// Fall back to flags when no .env-provided key is available.
		if *encryptionMasterKey == "" {
			log.Fatalf("config: %v (provide -encryption-key or set PUSHER_ENCRYPTION_MASTER_KEY)", err)
		}

		key, err := pusher.DecodeMasterKey(*encryptionMasterKey)
		if err != nil {
			log.Fatal(err)
		}
		opts = pusher.Options{Secure: true, AutoReconnect: true, EncryptionMasterKey: key}
	}

	key := opts.EncryptionMasterKey
	hash := sha256.Sum256(append([]byte(*channel), key...))
	key = hash[:]

	msg, err := pusher.EncryptPayload(key, []byte(*message))
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(string(msg))
}
