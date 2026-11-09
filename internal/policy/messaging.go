package policy

import (
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	// SenderFallback names a sender with no username.
	SenderFallback = "Someone"
	// SupportName names the replying team in a helpdesk conversation.
	SupportName = "Support"

	senderLimit = 80
)

// SenderName is the display name for a username. It never fails: a missing or
// unusable name is SenderFallback.
func SenderName(username string) string {
	name := strings.TrimSpace(username)
	if name == "" || utf8.RuneCountInString(name) > senderLimit || !utf8.ValidString(name) {
		return SenderFallback
	}
	for _, r := range name {
		if unicode.IsControl(r) || unicode.In(r, unicode.Bidi_Control) {
			return SenderFallback
		}
	}
	return name
}

// MessagingCopy is the title and body for a messaging kind. It names the sender
// and never includes the message text. ok is false for any other kind.
func MessagingCopy(kind, sender string) (title, body string, ok bool) {
	switch kind {
	case KindMessageReceived:
		return "New message", sender + " sent you a message.", true
	case KindMessageRequest:
		return "Message request", sender + " wants to message you.", true
	case KindMessageAccepted:
		return "Request accepted", sender + " accepted your message request.", true
	case KindHelpdeskReply:
		return "Support replied", SupportName + " sent you a message.", true
	default:
		return "", "", false
	}
}

// MessageTarget is the in-app path for a conversation thread.
func MessageTarget(conversationID int64) string {
	return "/messages/" + strconv.FormatInt(conversationID, 10)
}

// Stale reports an event older than staleAfter. A stale event stores its
// notification but must not alert.
func Stale(occurredAt, now time.Time, staleAfter time.Duration) bool {
	return now.Sub(occurredAt) > staleAfter
}

// MessagingExpiresAt is the alert deadline for a messaging notification. A stale
// event gets a deadline already in the past, so the fanout skips realtime and push.
func MessagingExpiresAt(occurredAt, now time.Time, lifetime, staleAfter time.Duration) time.Time {
	if Stale(occurredAt, now, staleAfter) {
		return occurredAt.Add(staleAfter)
	}
	return ExpiresAt(occurredAt, lifetime)
}
