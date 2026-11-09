package store

import (
	"embed"
	"fmt"
	"io/fs"
	"maps"

	"github.com/knadh/goyesql/v2"
)

type (
	// Queries are the named application statements.
	Queries struct {
		InsertNotification         string `query:"insert-notification"`
		SetNotificationRun         string `query:"set-notification-run"`
		LockNotification           string `query:"lock-notification"`
		MarkDisplayed              string `query:"mark-displayed"`
		MarkRead                   string `query:"mark-read"`
		LoadNotificationView       string `query:"load-notification-view"`
		LockInstallation           string `query:"lock-installation"`
		LockUser                   string `query:"lock-user"`
		SelectDevice               string `query:"select-device"`
		InsertDevice               string `query:"insert-device"`
		ClearDeviceDisabled        string `query:"clear-device-disabled"`
		DisableDevice              string `query:"disable-device"`
		SelectActiveLink           string `query:"select-active-link"`
		SelectLink                 string `query:"select-link"`
		InsertLink                 string `query:"insert-link"`
		RevokeLink                 string `query:"revoke-link"`
		MaxGeneration              string `query:"max-generation"`
		CountUserLinks             string `query:"count-user-links"`
		InsertSubscription         string `query:"insert-subscription"`
		DisableDeviceSubscriptions string `query:"disable-device-subscriptions"`
		DisableSubscription        string `query:"disable-subscription"`
		ActiveEndpointOwner        string `query:"active-endpoint-owner"`
		ActiveDeviceSubscription   string `query:"active-device-subscription"`
		SelectDeviceKinds          string `query:"select-device-kinds"`
		UpdateDeviceKinds          string `query:"update-device-kinds"`
		InsertDelivery             string `query:"insert-delivery"`
		SetDeliveryRun             string `query:"set-delivery-run"`
		LoadPushDelivery           string `query:"load-push-delivery"`
		RecordDeliveryStatus       string `query:"record-delivery-status"`
		RecordDeliveryAccepted     string `query:"record-delivery-accepted"`
		EligibleSubscriptions      string `query:"eligible-subscriptions"`
		DeliverySummary            string `query:"delivery-summary"`
		DeliverySummaries          string `query:"delivery-summaries"`
		ReconcileDeliveries        string `query:"reconcile-deliveries"`
		UpsertReceipt              string `query:"upsert-receipt"`
		BumpRevision               string `query:"bump-revision"`
		InsertChange               string `query:"insert-change"`
		SyncHead                   string `query:"sync-head"`
		ChangesAfter               string `query:"changes-after"`
		LatestChange               string `query:"latest-change"`
		NotificationsByIDs         string `query:"notifications-by-ids"`
		ReceiptsForLink            string `query:"receipts-for-link"`
		InsertPoolSwap             string `query:"insert-pool-swap"`
		SwapInitiators             string `query:"swap-initiators"`
		DeleteOldSwaps             string `query:"delete-old-swaps"`
	}
)

var (
	//go:embed queries/*.sql
	queryFS embed.FS
)

// LoadQueries reads the embedded goyesql files.
func LoadQueries() (*Queries, error) {
	merged := goyesql.Queries{}
	err := fs.WalkDir(queryFS, "queries", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		body, err := queryFS.ReadFile(path)
		if err != nil {
			return err
		}
		parsed, err := goyesql.ParseBytes(body)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		maps.Copy(merged, parsed)
		return nil
	})
	if err != nil {
		return nil, err
	}
	loaded := &Queries{}
	if err := goyesql.ScanToStruct(loaded, merged, nil); err != nil {
		return nil, err
	}
	return loaded, nil
}
