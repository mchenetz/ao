package orchestrator

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

type queuedJob struct {
	Job       executionJob
	AckID     string
	Retries   int
	FirstSeen string
	LastSeen  string
	LastError string
}

type QueueDLQMessage struct {
	ID        string                 `json:"id"`
	Payload   map[string]interface{} `json:"payload"`
	Retries   int                    `json:"retries"`
	LastError string                 `json:"lastError,omitempty"`
	FirstSeen string                 `json:"firstSeen,omitempty"`
	LastSeen  string                 `json:"lastSeen,omitempty"`
}

type JobQueue interface {
	Enqueue(job executionJob) bool
	Consume(ctx context.Context) (queuedJob, bool)
	Complete(ctx context.Context, msg queuedJob, success bool, retry bool)
	ListDLQ(ctx context.Context, limit int64, cursor string, since *time.Time) ([]QueueDLQMessage, error)
	ReplayDLQ(ctx context.Context, id string) error
	DiscardDLQ(ctx context.Context, id string) error
}

type inMemoryQueue struct {
	jobs chan executionJob
}

func NewInMemoryQueue(size int) JobQueue {
	if size <= 0 {
		size = 256
	}
	return &inMemoryQueue{jobs: make(chan executionJob, size)}
}

func (q *inMemoryQueue) Enqueue(job executionJob) bool {
	select {
	case q.jobs <- job:
		return true
	default:
		return false
	}
}

func (q *inMemoryQueue) Consume(ctx context.Context) (queuedJob, bool) {
	select {
	case <-ctx.Done():
		return queuedJob{}, false
	case job := <-q.jobs:
		return queuedJob{Job: job, AckID: "mem", Retries: 0}, true
	}
}

func (q *inMemoryQueue) Complete(_ context.Context, msg queuedJob, _ bool, retry bool) {
	if retry {
		_ = q.Enqueue(msg.Job)
	}
}

func (q *inMemoryQueue) ListDLQ(_ context.Context, _ int64, _ string, _ *time.Time) ([]QueueDLQMessage, error) {
	return []QueueDLQMessage{}, nil
}

func (q *inMemoryQueue) ReplayDLQ(_ context.Context, _ string) error {
	return nil
}

func (q *inMemoryQueue) DiscardDLQ(_ context.Context, _ string) error {
	return nil
}

type redisQueue struct {
	client          *redis.Client
	stream          string
	dlqStream       string
	group           string
	consumer        string
	visibility      time.Duration
	maxRedeliveries int
}

func NewRedisQueue(addr, password, key string, db int) JobQueue {
	if key == "" {
		key = "orchestrator:jobs"
	}
	q := &redisQueue{
		client:          redis.NewClient(&redis.Options{Addr: addr, Password: password, DB: db}),
		stream:          key,
		dlqStream:       key + ":dlq",
		group:           "orchestrator-workers",
		consumer:        "worker-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		visibility:      30 * time.Second,
		maxRedeliveries: 5,
	}
	ctx := context.Background()
	_, _ = q.client.XGroupCreateMkStream(ctx, q.stream, q.group, "$").Result()
	return q
}

func (q *redisQueue) Enqueue(job executionJob) bool {
	payload, err := json.Marshal(job)
	if err != nil {
		return false
	}
	values := map[string]interface{}{"payload": string(payload), "retries": 0}
	if err := q.client.XAdd(context.Background(), &redis.XAddArgs{Stream: q.stream, Values: values}).Err(); err != nil {
		return false
	}
	return true
}

func (q *redisQueue) Consume(ctx context.Context) (queuedJob, bool) {
	// First reclaim stale pending messages.
	claimed, _, err := q.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   q.stream,
		Group:    q.group,
		Consumer: q.consumer,
		MinIdle:  q.visibility,
		Start:    "0-0",
		Count:    1,
	}).Result()
	if err == nil && len(claimed) > 0 {
		if job, ok := q.parseMessage(claimed[0]); ok {
			return job, true
		}
	}

	streams, err := q.client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    q.group,
		Consumer: q.consumer,
		Streams:  []string{q.stream, ">"},
		Count:    1,
		Block:    2 * time.Second,
	}).Result()
	if err != nil {
		if ctx.Err() != nil {
			return queuedJob{}, false
		}
		return queuedJob{}, true
	}
	for _, stream := range streams {
		for _, msg := range stream.Messages {
			if job, ok := q.parseMessage(msg); ok {
				return job, true
			}
			q.Complete(ctx, queuedJob{AckID: msg.ID}, false, false)
		}
	}
	return queuedJob{}, true
}

func (q *redisQueue) parseMessage(msg redis.XMessage) (queuedJob, bool) {
	payloadRaw, ok := msg.Values["payload"]
	if !ok {
		return queuedJob{}, false
	}
	payloadStr, ok := payloadRaw.(string)
	if !ok {
		return queuedJob{}, false
	}
	retries := 0
	firstSeen := ""
	lastSeen := ""
	lastError := ""
	if raw, ok := msg.Values["retries"]; ok {
		switch v := raw.(type) {
		case int64:
			retries = int(v)
		case int:
			retries = v
		case string:
			if i, err := strconv.Atoi(v); err == nil {
				retries = i
			}
		}
	}
	if raw, ok := msg.Values["first_seen"]; ok {
		if v, ok := raw.(string); ok {
			firstSeen = v
		}
	}
	if raw, ok := msg.Values["last_seen"]; ok {
		if v, ok := raw.(string); ok {
			lastSeen = v
		}
	}
	if raw, ok := msg.Values["last_error"]; ok {
		if v, ok := raw.(string); ok {
			lastError = v
		}
	}
	var job executionJob
	if err := json.Unmarshal([]byte(payloadStr), &job); err != nil {
		return queuedJob{}, false
	}
	return queuedJob{Job: job, AckID: msg.ID, Retries: retries, FirstSeen: firstSeen, LastSeen: lastSeen, LastError: lastError}, true
}

func (q *redisQueue) Complete(ctx context.Context, msg queuedJob, success bool, retry bool) {
	if msg.AckID == "" || msg.AckID == "mem" {
		return
	}
	if retry {
		nextRetries := msg.Retries + 1
		payload, _ := json.Marshal(msg.Job)
		now := time.Now().UTC().Format(time.RFC3339Nano)
		firstSeen := msg.FirstSeen
		if firstSeen == "" {
			firstSeen = now
		}
		if nextRetries > q.maxRedeliveries {
			_ = q.client.XAdd(ctx, &redis.XAddArgs{Stream: q.dlqStream, Values: map[string]interface{}{
				"payload":    string(payload),
				"retries":    nextRetries,
				"first_seen": firstSeen,
				"last_seen":  now,
				"last_error": msg.LastError,
			}}).Err()
		} else {
			_ = q.client.XAdd(ctx, &redis.XAddArgs{Stream: q.stream, Values: map[string]interface{}{
				"payload":    string(payload),
				"retries":    nextRetries,
				"first_seen": firstSeen,
				"last_seen":  now,
				"last_error": msg.LastError,
			}}).Err()
		}
	}
	_ = q.client.XAck(ctx, q.stream, q.group, msg.AckID).Err()
	_ = q.client.XDel(ctx, q.stream, msg.AckID).Err()
	_ = success
}

func (q *redisQueue) ListDLQ(ctx context.Context, limit int64, cursor string, since *time.Time) ([]QueueDLQMessage, error) {
	if limit <= 0 {
		limit = 50
	}
	start := "+"
	if cursor != "" {
		start = "(" + cursor
	}
	streams, err := q.client.XRevRangeN(ctx, q.dlqStream, start, "-", limit).Result()
	if err != nil && err != redis.Nil {
		return nil, err
	}
	out := make([]QueueDLQMessage, 0, len(streams))
	for _, msg := range streams {
		retries := 0
		if raw, ok := msg.Values["retries"]; ok {
			switch v := raw.(type) {
			case int64:
				retries = int(v)
			case int:
				retries = v
			case string:
				if i, err := strconv.Atoi(v); err == nil {
					retries = i
				}
			}
		}
		payload := map[string]interface{}{}
		if p, ok := msg.Values["payload"].(string); ok {
			_ = json.Unmarshal([]byte(p), &payload)
		}
		firstSeen := ""
		if v, ok := msg.Values["first_seen"].(string); ok {
			firstSeen = v
		}
		lastSeen := ""
		if v, ok := msg.Values["last_seen"].(string); ok {
			lastSeen = v
		}
		lastError := ""
		if v, ok := msg.Values["last_error"].(string); ok {
			lastError = v
		}
		parsedLastSeen, ok := parseRFC3339Time(lastSeen)
		if since != nil && (!ok || parsedLastSeen.Before(*since)) {
			continue
		}
		out = append(out, QueueDLQMessage{ID: msg.ID, Payload: payload, Retries: retries, LastError: lastError, FirstSeen: firstSeen, LastSeen: lastSeen})
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out, nil
}

func parseRFC3339Time(v string) (time.Time, bool) {
	if v == "" {
		return time.Time{}, false
	}
	if ts, err := time.Parse(time.RFC3339Nano, v); err == nil {
		return ts, true
	}
	if ts, err := time.Parse(time.RFC3339, v); err == nil {
		return ts, true
	}
	return time.Time{}, false
}

func (q *redisQueue) ReplayDLQ(ctx context.Context, id string) error {
	msgs, err := q.client.XRange(ctx, q.dlqStream, id, id).Result()
	if err != nil {
		return err
	}
	if len(msgs) == 0 {
		return redis.Nil
	}
	msg := msgs[0]
	payload := msg.Values["payload"]
	if _, err := q.client.XAdd(ctx, &redis.XAddArgs{
		Stream: q.stream,
		Values: map[string]interface{}{"payload": payload, "retries": 0},
	}).Result(); err != nil {
		return err
	}
	return q.client.XDel(ctx, q.dlqStream, id).Err()
}

func (q *redisQueue) DiscardDLQ(ctx context.Context, id string) error {
	return q.client.XDel(ctx, q.dlqStream, id).Err()
}
