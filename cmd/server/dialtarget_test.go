package main

import (
	"testing"

	"go.mau.fi/whatsmeow/types"
)

func TestResolveRecipientKeepsLIDServer(t *testing.T) {
	jid, err := resolveRecipient("184855526691037@lid")
	if err != nil {
		t.Fatal(err)
	}
	if jid.Server != types.HiddenUserServer {
		t.Fatalf("server=%s", jid.Server)
	}
	if jid.User != "184855526691037" {
		t.Fatalf("user=%s", jid.User)
	}
}

func TestResolveRecipientPhoneIsPN(t *testing.T) {
	jid, err := resolveRecipient("+55 (41) 99880-0700")
	if err != nil {
		t.Fatal(err)
	}
	if jid.Server != types.DefaultUserServer {
		t.Fatalf("server=%s", jid.Server)
	}
	if jid.User != "5541998800700" {
		t.Fatalf("user=%s", jid.User)
	}
}
