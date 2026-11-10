package policy

import (
	"slices"
	"strings"
	"testing"
)

func TestDeclaredKinds(t *testing.T) {
	got, err := DeclaredKinds(nil)
	if err != nil || !slices.Equal(got, []string{"offramp.completed", "voucher.received"}) {
		t.Fatalf("absent = %v, %v", got, err)
	}
	got, err = DeclaredKinds([]string{"message.received", "voucher.received", "message.received", "helpdesk.reply"})
	if err != nil || !slices.Equal(got, []string{"helpdesk.reply", "message.received", "voucher.received"}) {
		t.Fatalf("declared = %v, %v", got, err)
	}
	got, err = DeclaredKinds([]string{})
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("empty = %#v, %v", got, err)
	}
	for _, bad := range []string{"", ".message", "message.", "message..received", "Message.received", "message received", strings.Repeat("a", 65)} {
		if _, err := DeclaredKinds([]string{bad}); err == nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	many := make([]string, 65)
	for i := range many {
		many[i] = "kind.k" + strings.Repeat("x", i)
	}
	if _, err := DeclaredKinds(many); err == nil {
		t.Fatal("accepted 65 kinds")
	}
}
