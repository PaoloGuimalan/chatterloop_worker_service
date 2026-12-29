package rabbitmq

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"
	"worker_service/internal/connections"
	"worker_service/internal/services/realmlifecycle"

	"github.com/jackc/pgx/v5"
	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/bson/primitive"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"
)

// A NOTICE line in a conversation - "maya joined", "leo added sam" - posted by
// a service that is not the Node server.
//
// The centred grey line both clients already draw for messageType "notif",
// which is how Node writes its own "X added Y" (NotificationMessageForConversations
// in server/reusables/models/messages.js). This is that, for everyone else:
// user_service publishes one job when an accepted invite puts somebody in a
// group or a server's channels, because Django and Node never call each other.
// Anything later that needs to say something in a thread - a role change, a
// rename - publishes the same job with its own sentence.
//
// # WHAT IT DOES, AND WHY EACH
//
//	THE MESSAGE, attributed to the actor, so the line sits in history.
//
//	THE CONVERSATION'S participant_ids, from the realm's members as they are
//	NOW. The chat list finds a conversation by participant_ids, and pushes for
//	later messages go to them: a member who joined without a message being
//	written would see no group in their chats and get no pushes for it until
//	somebody spoke. Node's SaveConversation sets them on the same write.
//
//	THE PREVIEW (last_message) and the un-archive, the way every message does.
//
//	A messages_list frame AND a contactslist frame to every member - the two
//	events Node sends for its own notices, so an open chat list picks up the
//	new group and an open thread shows the line.
//
//	A PUSH to members without a live connection, when the job asks for one -
//	Node pushes its "X added Y" the same way. Never to the actor.
//
// A realm with no chat - a voice room, a page - is skipped, as Node skips it.
type ConversationNoticePayload struct {
	ConversationID string `json:"conversation_id"`
	// Who the line is from: the person who joined, the one who did the adding.
	ActorEntityID string `json:"actor_entity_id"`
	// The line, already written by the publisher - the same arrangement as
	// send_email, so its wording lives in one place.
	Text         string    `json:"text"`
	Push         bool      `json:"push"`
	EventID      string    `json:"event_id,omitempty"`
	EventVersion time.Time `json:"event_version,omitempty"`
	Event        bson.M    `json:"event,omitempty"`
}

const eventContactsList = "contactslist"

// noticeConversationType is the conversationType a realm's notices are stored
// under, and false for a realm whose conversation has no chat to write in.
// Node's normalizeConversationType, plus its voice/page refusal.
func noticeConversationType(realmType string) (string, bool) {
	switch strings.ToLower(realmType) {
	case "voice", "page", "community", "event":
		return "", false
	case "server":
		return "channel", true
	case "":
		return "single", true
	default:
		return strings.ToLower(realmType), true
	}
}

// PostConversationNotice stores one notice line and announces it. See the top
// of this file for each step. Only the insert can fail the job; everything
// after it is best effort, because the line is in history either way and a
// retry would post it twice.
func PostConversationNotice(ctx context.Context, p ConversationNoticePayload) error {
	p.Text = strings.TrimSpace(p.Text)
	if p.ConversationID == "" || p.ActorEntityID == "" || p.Text == "" {
		return fmt.Errorf("%w: conversation_id, actor_entity_id and text are required", ErrDrop)
	}
	pool := connections.Pool()
	if pool == nil {
		return fmt.Errorf("postgres is not connected")
	}
	allowed, err := communityChatAllowed(ctx, pool, p.ConversationID, p.ActorEntityID)
	if err != nil {
		return err
	}
	if !allowed {
		return nil
	}

	messages := connections.Collection("messages")
	if messages == nil {
		return fmt.Errorf("mongo is not connected")
	}

	realm, isRealm, err := realmOf(ctx, p.ConversationID)
	if err != nil {
		return err
	}
	var members []string
	var scopeTx pgx.Tx
	conversationType := "single"
	conversationName := ""
	if isRealm {
		scopeTx, err = pool.Begin(ctx)
		if err != nil {
			return err
		}
		defer scopeTx.Rollback(ctx)
		if err := realmlifecycle.LockActiveScopes(ctx, scopeTx, p.ConversationID, p.ActorEntityID); err != nil {
			if errors.Is(err, realmlifecycle.ErrScopeUnavailable) {
				return nil
			}
			return err
		}
		if allowed, err := communityChatAllowed(ctx, scopeTx, p.ConversationID, p.ActorEntityID); err != nil {
			return err
		} else if !allowed {
			return nil
		}
		var hasChat bool
		conversationType, hasChat = noticeConversationType(realm.Type)
		if !hasChat {
			return nil
		}
		conversationName = realm.Name
		members = realmMembers(ctx, p.ConversationID)
	} else {
		// Not a realm - a direct conversation. Its participants are whoever
		// the conversation already lists.
		members, conversationType = conversationFacts(ctx, p.ConversationID)
	}

	if len(members) == 0 && (!isRealm || p.EventID == "") {
		// A deleted realm must not be recreated as a direct conversation by a
		// delayed join notice. Existing direct conversations retain their members.
		return nil
	}
	messageID := newMessageID()
	now := time.Now().UTC()

	document := bson.M{
		"messageID":      messageID,
		"conversationID": p.ConversationID,
		// Nothing sent this optimistically - a value no client's can match.
		"pendingID":        "notice-" + messageID,
		"sender":           p.ActorEntityID,
		"receivers":        stringsToBSON(members),
		"seeners":          bson.A{},
		"content":          p.Text,
		"conversationType": conversationType,
		"messageDate":      now,
		"isReply":          false,
		"replyingTo":       "",
		"reactions":        bson.A{},
		"isDeleted":        false,
		"messageType":      "notif",
	}
	if p.EventID == "" {
		if _, err := messages.InsertOne(ctx, document); err != nil {
			return fmt.Errorf("could not store the notice: %w", err)
		}
	} else {
		if !isRealm || conversationType != "group" || p.EventVersion.IsZero() || p.Event["id"] != p.EventID {
			return nil
		}
		var inserted, changed bool
		messageID, inserted, changed, err = saveEventConversationNotice(ctx, scopeTx, messages, p, document,
			containsEntity(members, p.ActorEntityID))
		if err != nil {
			return err
		}
		if !inserted {
			if changed {
				publishNoticeMessages(ctx, p, members)
			}
			return nil
		}
	}

	saveNoticeConversation(ctx, p, messageID, conversationType, members, now)
	unarchiveForEveryone(ctx, p.ConversationID)

	publishNoticeMessages(ctx, p, members)
	publishToEntities(ctx, members, eventContactsList, map[string]any{
		"status": true, "auth": true, "result": "",
		"message": p.Text,
	})

	if p.Push {
		name, avatar := senderOf(ctx, p.ActorEntityID)
		push := noticePush(p, messageID, conversationName, isRealm, name, avatar, members, now)
		if len(push.EntityIDs) > 0 {
			SendPush(ctx, push)
		}
	}
	return nil
}

func saveEventConversationNotice(ctx context.Context, tx pgx.Tx, messages *mongo.Collection, p ConversationNoticePayload, document bson.M, actorInGroup bool) (string, bool, bool, error) {
	var eventID string
	err := tx.QueryRow(ctx, `SELECT id FROM community_realm WHERE id=$1 AND parent_id=$2 AND created_by_id=$3
		AND type='event' AND is_active AND deletion_requested_at IS NULL FOR UPDATE`, p.EventID, p.ConversationID,
		p.ActorEntityID).Scan(&eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, false, nil
	}
	if err != nil {
		return "", false, false, err
	}
	var access string
	var canceled, published bool
	err = tx.QueryRow(ctx, `
		SELECT s.access, s.canceled_at IS NOT NULL, s.announcement_reference IS NOT NULL FROM event_series s
		WHERE s.realm_id=$1 AND s.access<>'only_me' AND s.announcement_status='pending' AND s.updated_at=$2
		  AND EXISTS (SELECT 1 FROM core_variable WHERE key='features' AND value #> '{calendar,enable}' = 'true'::jsonb)
		FOR UPDATE`, eventID, p.EventVersion).Scan(&access, &canceled, &published)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, false, nil
	}
	if err != nil {
		return "", false, false, err
	}
	if p.Event["access"] != access || (canceled && p.Event["status"] != "canceled") {
		return "", false, false, nil
	}
	delete(p.Event, "external_meeting_url")
	delete(p.Event, "conference")
	p.Event["description"] = nil
	p.Event["venue"] = nil
	messageID := "event-" + p.EventID
	document["messageID"] = messageID
	document["pendingID"] = messageID
	document["messageType"] = "event"
	document["seeners"] = bson.A{p.ActorEntityID}
	content := bson.M{"event_id": p.EventID, "text": p.Text, "event": p.Event}
	key := sha256.Sum256([]byte(messageID))
	var documentID primitive.ObjectID
	copy(documentID[:], key[:len(documentID)])
	filter := bson.M{"_id": documentID, "messageType": "event", "conversationID": p.ConversationID, "isDeleted": false}
	update := bson.M{"$set": bson.M{"content": content}}
	// First attempt an insert (idempotent if the message already exists), then update the existing content.
	inserted := false
	if actorInGroup && !canceled && !published {
		document["content"] = content
		saved, err := messages.UpdateOne(ctx, bson.M{"_id": documentID}, bson.M{"$setOnInsert": document}, options.Update().SetUpsert(true))
		if err != nil {
			return "", false, false, err
		}
		inserted = saved.UpsertedCount > 0
	}
	matched := inserted
	if !inserted {
		saved, err := messages.UpdateOne(ctx, filter, update)
		if err != nil {
			return "", false, false, err
		}
		matched = saved.MatchedCount > 0
	}
	status, reference := "none", ""
	if matched {
		status, reference = "published", messageID
	}
	if _, err := tx.Exec(ctx, `UPDATE event_series SET announcement_status=$2, announcement_reference=NULLIF($3,'') WHERE realm_id=$1`,
		p.EventID, status, reference); err != nil {
		return "", false, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", false, false, err
	}
	return messageID, inserted, matched, nil
}

func publishNoticeMessages(ctx context.Context, p ConversationNoticePayload, members []string) {
	publishToEntities(ctx, members, eventMessagesList, map[string]any{
		"status": true, "auth": true, "onseen": false, "result": "",
		"message": map[string]any{
			"conversationID": p.ConversationID,
			"entityID":       p.ActorEntityID,
		},
	})
}

func containsEntity(members []string, entityID string) bool {
	for _, member := range members {
		if member == entityID {
			return true
		}
	}
	return false
}

type noticeRealm struct {
	Type string
	Name string
}

// realmOf reads the realm a conversation belongs to - a group's or a
// channel's conversation id IS its realm_id. False for a direct conversation.
func realmOf(ctx context.Context, conversationID string) (noticeRealm, bool, error) {
	pool := connections.Pool()
	if pool == nil {
		return noticeRealm{}, false, fmt.Errorf("postgres is not connected")
	}
	var realm noticeRealm
	err := pool.QueryRow(ctx,
		`SELECT coalesce(type, ''), coalesce(name, '')
		   FROM community_realm WHERE realm_id = $1`,
		conversationID,
	).Scan(&realm.Type, &realm.Name)
	if err != nil {
		if err != pgx.ErrNoRows {
			slog.Warn("could not read the realm", "conversation_id", conversationID, "error", err)
		}
		if err == pgx.ErrNoRows {
			return noticeRealm{}, false, nil
		}
		return noticeRealm{}, false, err
	}
	return realm, true, nil
}

// realmMembers is everyone in the realm now - users, pages and bots alike, as
// Node's GetAllReceivers reads them.
func realmMembers(ctx context.Context, realmID string) []string {
	rows, err := connections.Pool().Query(ctx,
		`SELECT entity_id::text FROM community_member WHERE realm_id = $1`, realmID)
	if err != nil {
		slog.Warn("could not read the members", "realm_id", realmID, "error", err)
		return nil
	}
	defer rows.Close()

	var members []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err == nil && id != "" {
			members = append(members, id)
		}
	}
	return members
}

// saveNoticeConversation is Node's SaveConversation for this message: the
// preview, the participants, and the conversation itself if this is the first
// thing ever written in it.
func saveNoticeConversation(ctx context.Context, p ConversationNoticePayload, messageID, conversationType string, members []string, at time.Time) {
	conversations := connections.Collection("conversations")
	if conversations == nil {
		return
	}

	messageType, seeners := "notif", bson.A{}
	if p.EventID != "" {
		messageType, seeners = "event", bson.A{p.ActorEntityID}
	}
	set := bson.M{
		"conversationType": conversationType,
		"senderType":       "user",
		"authorRealm":      nil,
		"last_message": bson.M{
			"messageID": messageID,
			"sender":    p.ActorEntityID,
			// "text" here, "content" on the message - see updateConversationPreview.
			"text":        p.Text,
			"messageDate": at,
			"messageType": messageType,
			"isDeleted":   false,
			"seeners":     seeners,
		},
		"updatedAt": at,
	}
	// Never emptied: a members read that failed must not take everybody out of
	// the conversation.
	if len(members) > 0 {
		set["participant_ids"] = stringsToBSON(members)
	}

	_, err := conversations.UpdateOne(ctx,
		bson.M{"conversationID": p.ConversationID},
		bson.M{"$set": set, "$setOnInsert": bson.M{"createdAt": at}},
		options.Update().SetUpsert(true),
	)
	if err != nil {
		slog.Warn("could not update the conversation",
			"conversation_id", p.ConversationID, "error", err)
	}
}

// senderOf is the actor's display name and picture, across all three kinds of
// entity, for the push. Empty strings when it cannot be read - the push still
// goes, the app falls back to the conversation's name.
func senderOf(ctx context.Context, entityID string) (string, string) {
	pool := connections.Pool()
	if pool == nil {
		return "", ""
	}
	var name, profile string
	err := pool.QueryRow(ctx, `
		SELECT coalesce(nullif(btrim(coalesce(u.first_name,'') || ' ' || coalesce(u.last_name,'')), ''),
		                r.name, b.name, ''),
		       coalesce(u.profile, r.profile, b.profile, '')
		  FROM entity_entity e
		  LEFT JOIN user_account u ON u.entity_id = e.id AND e.type = 'user'
		  LEFT JOIN community_realm r ON r.entity_id = e.id AND e.type = 'realm'
		  LEFT JOIN bot_bot b ON b.entity_id = e.id AND e.type = 'bot'
		 WHERE e.id::text = $1`, entityID).Scan(&name, &profile)
	if err != nil {
		return "", ""
	}
	if profile == "none" || profile == "N/A" {
		profile = ""
	}
	return name, profile
}

// noticePush is the push Node's push.sendMessage builds for its notices - the
// message channel, keyed to the conversation so the app threads it there -
// addressed to every member but the actor.
func noticePush(p ConversationNoticePayload, messageID, conversationName string, isGroup bool, senderName, senderAvatar string, members []string, at time.Time) SendPushPayload {
	receivers := make([]string, 0, len(members))
	for _, id := range members {
		if id != "" && id != p.ActorEntityID {
			receivers = append(receivers, id)
		}
	}

	title := senderName
	body := p.Text
	if isGroup {
		title = conversationName
		if senderName != "" {
			body = senderName + ": " + p.Text
		}
	}

	data := map[string]string{
		"type":           "message",
		"conversationId": p.ConversationID,
		"isGroup":        strconv.FormatBool(isGroup),
		"senderId":       p.ActorEntityID,
		"body":           p.Text,
		"sentAt":         strconv.FormatInt(at.UnixMilli(), 10),
		"messageId":      messageID,
	}
	// FCM refuses the whole message over one empty value, so the optional
	// ones are left out rather than sent blank - as Node's send() does.
	for key, value := range map[string]string{
		"conversationName": conversationName,
		"senderName":       senderName,
		"senderAvatarUrl":  senderAvatar,
	} {
		if value != "" {
			data[key] = value
		}
	}

	return SendPushPayload{
		EntityIDs: receivers,
		Channel:   ChannelMessages,
		Title:     title,
		Body:      body,
		Tag:       p.ConversationID,
		Data:      data,
	}
}

func stringsToBSON(values []string) bson.A {
	out := bson.A{}
	for _, value := range values {
		out = append(out, value)
	}
	return out
}
