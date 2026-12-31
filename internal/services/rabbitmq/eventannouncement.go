package rabbitmq

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
	"worker_service/internal/connections"
	"worker_service/internal/services/realmlifecycle"
)

const eventPostNoticeType = "event_post_created"

func communityEventAnnouncementCopy(event, organizer, community string, hostedByCommunity bool) (string, string) {
	title := strings.Join(strings.Fields(event), " ")
	if title == "" {
		title = "New event"
	}
	if hostedByCommunity {
		return title, fmt.Sprintf("Hosted by %s.", community)
	}
	return title, fmt.Sprintf("%s is hosting in %s.", organizer, community)
}

// Recheck the current announcement and audience after indexing a feed page.
// Personal announcements use the feed. An alert belongs to the hosting realm's audience.
func notifyEventPost(ctx context.Context, db fanoutDB, postID string, at time.Time, feedRows []feedIndexRow) error {
	ids := make([]string, 0, len(feedRows))
	for _, row := range feedRows {
		ids = append(ids, row.RecipientID)
	}
	rows, err := db.Query(ctx, `
		SELECT DISTINCT recipient.id, s.host_entity_id, host.type, host.entity_id, host.name, s.title,
			COALESCE(NULLIF(TRIM(organizer_realm.name), ''),
				NULLIF(TRIM(CONCAT_WS(' ', organizer.first_name, organizer.last_name)), ''),
				NULLIF(organizer.username, ''), 'A member')
		FROM event_series s
		JOIN community_realm event ON event.id=s.realm_id
		JOIN community_realm host ON host.id=event.parent_id AND host.type IN ('community','page')
		JOIN newsfeed_post p ON p.post_id=s.announcement_reference AND p.entity_id=s.host_entity_id
		JOIN entity_entity recipient ON recipient.id=ANY($2::text[])
		LEFT JOIN user_account u ON u.entity_id=recipient.id
		LEFT JOIN community_realm page ON page.entity_id=recipient.id AND page.type='page'
		LEFT JOIN community_realm organizer_realm ON organizer_realm.entity_id=s.host_entity_id
		LEFT JOIN user_account organizer ON organizer.entity_id=s.host_entity_id
		WHERE p.post_id=$1 AND p.content_type='event' AND p.deleted_at IS NULL AND NOT p.is_archived
		  AND p.approval=1 AND p.privacy_status IN ('public','connections')
		  AND s.canceled_at IS NULL AND s.access<>'only_me' AND `+realmlifecycle.ActiveRealmSQL("event")+`
		  AND recipient.id NOT IN (s.host_entity_id,event.created_by_id)
		  AND ((recipient.type='user' AND u.is_active AND u.is_verified) OR (recipient.type='realm' AND page.is_active AND page.deletion_requested_at IS NULL))
		  AND NOT EXISTS (SELECT 1 FROM entity_block b
		    WHERE (b.blocker_id=recipient.id AND b.blocked_id IN (s.host_entity_id,event.created_by_id))
		      OR (b.blocked_id=recipient.id AND b.blocker_id IN (s.host_entity_id,event.created_by_id)))
		  AND EXISTS (SELECT 1 FROM community_member m JOIN entity_role role
		        ON role.id=m.role_id AND role.realm_id=m.realm_id WHERE m.realm_id=host.id AND m.entity_id=recipient.id)
		  AND (p.privacy_status='public' OR EXISTS (SELECT 1 FROM entity_connection c WHERE c.status
		        AND ((c.action_by_id=recipient.id AND c.involved_entity_id=s.host_entity_id)
		          OR (c.involved_entity_id=recipient.id AND c.action_by_id=s.host_entity_id))))`, postID, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	var notices []mongo.WriteModel
	var recipients []string
	title, details := "New event", "Your page announced an event."
	metadata := map[string]any{"type": eventPostNoticeType, "post_id": postID}
	for rows.Next() {
		var id, sender, hostType, parentEntity, parentName, eventTitle, organizer string
		if err := rows.Scan(&id, &sender, &hostType, &parentEntity, &parentName, &eventTitle, &organizer); err != nil {
			return err
		}
		if hostType == "community" {
			title, details = communityEventAnnouncementCopy(eventTitle, organizer, parentName, sender == parentEntity)
			metadata["community_entity_id"] = parentEntity
			// Keep the announcement in the community notification scope.
			sender = parentEntity
		}
		key := sha256.Sum256([]byte(eventPostNoticeType + "\x00" + postID + "\x00" + id))
		var documentID primitive.ObjectID
		copy(documentID[:], key[:len(documentID)])
		notice := bson.M{
			"notificationID": "NTF_" + documentID.Hex(), "type": eventPostNoticeType,
			"referenceID": postID, "referenceStatus": true, "isRead": false, "is_anonymous": false,
			"toUserID": id, "fromUserID": sender, "date": bson.M{"date": at.Format(time.RFC3339Nano)},
			"target":  bson.M{"type": "post", "supportingID": postID},
			"content": bson.M{"headline": title, "details": details},
		}
		notices = append(notices, mongo.NewUpdateOneModel().SetFilter(bson.M{"_id": documentID}).
			SetUpdate(bson.M{"$setOnInsert": notice}).SetUpsert(true))
		recipients = append(recipients, id)
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(notices) == 0 {
		return nil
	}
	collection := connections.Collection("notifications")
	if collection == nil {
		return fmt.Errorf("mongo is not connected")
	}
	result, err := collection.BulkWrite(ctx, notices, options.BulkWrite().SetOrdered(false))
	if err != nil {
		return err
	}
	var delivered []string
	for index := range result.UpsertedIDs {
		delivered = append(delivered, recipients[index])
	}
	if len(delivered) == 0 {
		return nil
	}
	publishToEntities(ctx, delivered, "notifications", map[string]any{
		"status": true, "auth": true, "message": details,
		"result": metadata,
	})
	SendPush(ctx, SendPushPayload{
		EntityIDs: delivered, Title: title, Body: details, Channel: ChannelActivity, Tag: "event-post-" + postID,
		Data: map[string]string{"type": eventPostNoticeType, "title": title, "body": details, "route": "/post/" + url.PathEscape(postID)},
	})
	return nil
}
