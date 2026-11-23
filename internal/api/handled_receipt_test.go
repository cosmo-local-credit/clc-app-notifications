package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/require"
)

func TestDeliveryReceiptSeparatesHandlingDisplayAndRead(t *testing.T) {
	for _, tc := range []struct {
		name           string
		shown, handled bool
	}{
		{name: "received only"},
		{name: "shown", shown: true},
		{name: "handled silently", handled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := openGate(t)
			registration := fx.register(t, allClientKinds)
			fx.note(t, "message.received", "messaging:receipt")
			page := fx.sync(t, registration, "", allClientKinds)
			require.Len(t, page.Messages, 1)
			id := page.Messages[0].NotificationID
			request := map[string]any{
				"deviceId": gateDevice, "registrationId": registration,
				"notificationId": id, "receivedAt": "2000-01-01T00:00:00Z",
				"walletAddressTarget": gateWallet,
			}
			if tc.shown {
				request["shownAt"] = "2000-01-01T00:00:00Z"
			}
			if tc.handled {
				request["handledInApp"] = true
			}
			before := time.Now().Add(-time.Second)
			rec := fx.post(t, "acks/delivery", request)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			first, err := fx.pg.LoadNotification(t.Context(), fx.pool, id)
			require.NoError(t, err)
			require.Equal(t, tc.shown, first.Displayed)
			require.Nil(t, first.ReadAt)
			require.Equal(t, tc.handled, first.HandledInAppAt != nil)
			if tc.handled {
				require.True(t, first.HandledInAppAt.After(before))
				require.True(t, first.HandledInAppAt.Before(time.Now().Add(time.Second)))
			}
			var received, shown, clicked, handled *time.Time
			require.NoError(t, fx.pool.QueryRow(t.Context(), `SELECT received_at, shown_at, clicked_at, handled_in_app_at
                FROM notification_receipts WHERE notification_id = $1 AND device_link_id = $2`, id, registration).
				Scan(&received, &shown, &clicked, &handled))
			require.NotNil(t, received)
			require.True(t, received.After(before), "client timestamps must not control server state")
			require.Equal(t, tc.shown, shown != nil)
			require.Nil(t, clicked)
			require.Equal(t, tc.handled, handled != nil)
			head, err := fx.pg.SyncHead(t.Context(), fx.pool, "42")
			require.NoError(t, err)
			rec = fx.post(t, "acks/delivery", request)
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			next, err := fx.pg.SyncHead(t.Context(), fx.pool, "42")
			require.NoError(t, err)
			require.Equal(t, head, next, "duplicate receipts must not append sync history")
			again, err := fx.pg.LoadNotification(t.Context(), fx.pool, id)
			require.NoError(t, err)
			require.Equal(t, first.HandledInAppAt, again.HandledInAppAt)
			if tc.handled {
				// Another installation can avoid replay without receiving a fabricated shown/read receipt.
				inbox, err := fx.pg.InboxPage(t.Context(), fx.pool, store.InboxQuery{
					UserID: "42", After: 0, Watermark: head, Limit: 50,
				})
				require.NoError(t, err)
				require.Len(t, inbox.Messages, 1)
				require.NotEmpty(t, inbox.Messages[0].HandledInAppAt)
				require.Empty(t, inbox.Messages[0].ShownAt)
				require.Empty(t, inbox.Messages[0].ReadAt)
			}
		})
	}
}

func TestHandledReceiptCannotCrossRegistrationOrUser(t *testing.T) {
	fx := openGate(t)
	registration := fx.register(t, allClientKinds)
	fx.note(t, "message.received", "messaging:scoped")
	page := fx.sync(t, registration, "", allClientKinds)
	require.Len(t, page.Messages, 1)
	id := page.Messages[0].NotificationID
	base := func() map[string]any {
		return map[string]any{
			"deviceId": gateDevice, "registrationId": registration,
			"notificationId": id, "handledInApp": true,
			"walletAddressTarget": gateWallet,
		}
	}
	for _, tc := range []struct {
		name, field string
		value       any
		status      int
	}{
		{"wrong wallet", "walletAddressTarget", "0x2222222222222222222222222222222222222222", http.StatusBadRequest},
		{"unknown registration", "registrationId", uuid.NewString(), http.StatusNotFound},
		{"wrong installation", "deviceId", "other-phone", http.StatusUnauthorized},
		{"unknown notification", "notificationId", uuid.NewString(), http.StatusNotFound},
		{"invalid flag", "handledInApp", "true", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := base()
			body[tc.field] = tc.value
			rec := fx.post(t, "acks/delivery", body)
			require.Equal(t, tc.status, rec.Code, rec.Body.String())
		})
	}
	require.NoError(t, pgx.BeginFunc(t.Context(), fx.pool, func(tx pgx.Tx) error {
		_, _, err := fx.pg.InsertNotification(t.Context(), tx, store.Notification{
			EventID: "other-user", UserID: "99", Kind: "message.received", Severity: "medium",
			Title: "Other", Body: "Other", DeliveryExpiresAt: time.Now().Add(time.Hour),
		})
		return err
	}))
	var other string
	require.NoError(t, fx.pool.QueryRow(t.Context(), "SELECT id::text FROM notifications WHERE user_id = '99'").Scan(&other))
	body := base()
	body["notificationId"] = other
	rec := fx.post(t, "acks/delivery", body)
	require.Equal(t, http.StatusNotFound, rec.Code, rec.Body.String())
	// An old captured registration remains an idempotent no-op after unlinking.
	rec = fx.post(t, "devices/unlink-wallet", map[string]any{"deviceId": gateDevice, "registrationId": registration})
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	rec = fx.post(t, "acks/delivery", base())
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	stored, err := fx.pg.LoadNotification(t.Context(), fx.pool, id)
	require.NoError(t, err)
	require.Nil(t, stored.HandledInAppAt)
	require.Nil(t, stored.DisplayedAt)
	require.Nil(t, stored.ReadAt)
}

func TestHandledReceiptFailureRollsBackAndCanRetry(t *testing.T) {
	fx := openGate(t)
	t.Cleanup(func() {
		_, err := fx.pool.Exec(context.Background(), "DROP FUNCTION IF EXISTS reject_handled_receipt() CASCADE")
		require.NoError(t, err)
	})
	registration := fx.register(t, allClientKinds)
	fx.note(t, "message.received", "messaging:atomic-handling")
	page := fx.sync(t, registration, "", allClientKinds)
	require.Len(t, page.Messages, 1)
	id := page.Messages[0].NotificationID
	_, err := fx.pool.Exec(t.Context(), `
		CREATE OR REPLACE FUNCTION reject_handled_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'temporary receipt failure'; END $$;
		CREATE TRIGGER reject_handled_receipt BEFORE UPDATE OF handled_in_app_at ON notifications
		FOR EACH ROW EXECUTE FUNCTION reject_handled_receipt()`)
	require.NoError(t, err)
	body := map[string]any{
		"deviceId": gateDevice, "registrationId": registration,
		"notificationId": id, "handledInApp": true, "walletAddressTarget": gateWallet,
	}
	rec := fx.post(t, "acks/delivery", body)
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	stored, err := fx.pg.LoadNotification(t.Context(), fx.pool, id)
	require.NoError(t, err)
	require.Nil(t, stored.HandledInAppAt)
	require.Nil(t, stored.DisplayedAt)
	require.Nil(t, stored.ReadAt)
	var receipts int
	require.NoError(t, fx.pool.QueryRow(t.Context(), "SELECT count(*) FROM notification_receipts WHERE notification_id = $1", id).Scan(&receipts))
	require.Zero(t, receipts, "a failed quiet transition must roll back its device receipt")
	_, err = fx.pool.Exec(t.Context(), "DROP TRIGGER reject_handled_receipt ON notifications")
	require.NoError(t, err)
	rec = fx.post(t, "acks/delivery", body)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	stored, err = fx.pg.LoadNotification(t.Context(), fx.pool, id)
	require.NoError(t, err)
	require.NotNil(t, stored.HandledInAppAt)
	require.Nil(t, stored.DisplayedAt)
	require.Nil(t, stored.ReadAt)
}
