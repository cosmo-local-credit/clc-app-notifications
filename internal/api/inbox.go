package api

import (
	"errors"
	"net/http"
	"time"

	"github.com/cosmo-local-credit/clc-notifications/internal/authn"
	"github.com/cosmo-local-credit/clc-notifications/internal/store"
	"github.com/cosmo-local-credit/clc-notifications/internal/wire"
	"github.com/cosmo-local-credit/clc-notifications/pkg/api"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/labstack/echo/v5"
)

type (
	syncBody struct {
		DeviceID       string   `json:"deviceId"`
		RegistrationID string   `json:"registrationId"`
		LastSyncCursor string   `json:"lastSyncCursor"`
		Kinds          []string `json:"kinds"`
	}

	syncResponse struct {
		DeletedIDs     []string        `json:"deletedIds"`
		Messages       []wire.Message  `json:"messages"`
		NextSyncCursor string          `json:"nextSyncCursor"`
		HasMore        bool            `json:"hasMore"`
		ResetRequired  bool            `json:"resetRequired"`
		Deletions      []wire.Deletion `json:"deletions"`
	}
)

func (a *API) sync(c *echo.Context) error {
	session, err := a.session(c)
	if err != nil {
		return err
	}
	hash, err := a.proof(c)
	if err != nil {
		return err
	}
	var body syncBody
	if err := bindJSON(c, &body); err != nil {
		return err
	}
	if !validDeviceID(body.DeviceID) || uuid.Validate(body.RegistrationID) != nil {
		return fail(http.StatusBadRequest, api.ErrCodeValidationFailed, "device id and registration id are required")
	}
	declared, err := declaredKinds(body.Kinds)
	if err != nil {
		return err
	}
	var page store.InboxPage
	var next string
	reset := false
	err = a.withTx(c.Request().Context(), func(tx pgx.Tx) error {
		link, err := a.ownedLink(c, tx, session, body.DeviceID, body.RegistrationID, hash)
		if err != nil {
			return err
		}
		kinds, err := a.pg.DeclareKinds(c.Request().Context(), tx, body.DeviceID, declared)
		if err != nil {
			return mapErr(err)
		}
		cursor, expired, err := a.openSyncCursor(body.LastSyncCursor, session.UserID)
		if err != nil {
			return err
		}
		head, err := a.pg.SyncHead(c.Request().Context(), tx, session.UserID)
		if err != nil {
			return err
		}
		// A grown kind set refills the inbox with the kinds that were filtered out before.
		grown := body.LastSyncCursor != "" && cursor.KindsEpoch < kinds.Epoch
		after, watermark, resetPage := snapshot(cursor, head, expired || grown || body.LastSyncCursor == "")
		if body.LastSyncCursor == "" {
			resetPage = false
		}
		reset = resetPage
		page, err = a.pg.InboxPage(c.Request().Context(), tx, store.InboxQuery{
			UserID:    session.UserID,
			DeviceID:  body.DeviceID,
			LinkID:    link.ID,
			After:     after,
			Watermark: watermark,
			Limit:     a.cfg.Inbox.PageSize,
			Kinds:     kinds.Kinds,
		})
		if err != nil {
			return err
		}
		nextRev := max(after, page.LastRevision)
		if !page.HasMore {
			nextRev = watermark
		}
		next, err = authn.IssueCursor(a.cfg.Cursor.Secret, authn.Cursor{
			Environment: a.cfg.API.Environment,
			UserID:      session.UserID,
			FeedVersion: a.cfg.Inbox.FeedVersion,
			Watermark:   watermark,
			Revision:    nextRev,
			KindsEpoch:  kinds.Epoch,
			ExpiresAt:   time.Now().Add(a.cfg.Inbox.CursorTTL),
		})
		return err
	})
	if err != nil {
		return err
	}
	if page.Messages == nil {
		page.Messages = []wire.Message{}
	}
	if page.DeletedIDs == nil {
		page.DeletedIDs = []string{}
	}
	if page.Deletions == nil {
		page.Deletions = []wire.Deletion{}
	}
	return a.write(c, http.StatusOK, syncResponse{
		DeletedIDs:     page.DeletedIDs,
		Messages:       page.Messages,
		NextSyncCursor: next,
		HasMore:        page.HasMore,
		ResetRequired:  reset,
		Deletions:      page.Deletions,
	})
}

func (a *API) ownedLink(c *echo.Context, tx pgx.Tx, session authn.Session, deviceID, registrationID string, hash []byte) (store.Link, error) {
	link, err := a.pg.LinkForProof(c.Request().Context(), tx, deviceID, registrationID, hash)
	if err != nil {
		return store.Link{}, mapErr(err)
	}
	if link.Revoked || link.UserID != session.UserID {
		return store.Link{}, fail(http.StatusForbidden, api.ErrCodeForbidden, "registration is not owned by the session")
	}
	return link, nil
}

func (a *API) openSyncCursor(token, userID string) (authn.Cursor, bool, error) {
	if token == "" {
		return authn.Cursor{UserID: userID, Environment: a.cfg.API.Environment, FeedVersion: a.cfg.Inbox.FeedVersion}, false, nil
	}
	cursor, err := authn.OpenCursor(a.cfg.Cursor.Secret, a.cfg.API.Environment, userID, a.cfg.Inbox.FeedVersion, token, time.Now())
	if errors.Is(err, authn.ErrCursorExpired) {
		return cursor, true, nil
	}
	if err != nil {
		return authn.Cursor{}, false, mapErr(err)
	}
	return cursor, false, nil
}

func snapshot(cursor authn.Cursor, head int64, reset bool) (after, watermark int64, resetPage bool) {
	if reset || (cursor.Watermark == 0 && cursor.Revision == 0) {
		return 0, head, reset
	}
	if cursor.Revision >= cursor.Watermark {
		if head < cursor.Revision {
			return cursor.Revision, cursor.Revision, false
		}
		return cursor.Revision, head, false
	}
	return cursor.Revision, cursor.Watermark, false
}
