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
	flag.Parse()

	if *encryptionMasterKey == "" {
		log.Fatal("provide an encryption key with -encryption-key")
	}
	if *message == "" {
		log.Fatalf("provide a message to be encrypted")
	}
	if *channel == "" {
		log.Fatalf("provide a channel name for the encryption")
	}

	key, err := pusher.DecodeMasterKey(*encryptionMasterKey)
	if err != nil {
		log.Fatal(err)
	}

	hash := sha256.Sum256(append([]byte(*channel), key...))
	key = hash[:]

	msg, err := pusher.EncryptPayload(key, []byte(*message))
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(string(msg))
}
