// taskmesh-mq-bench 独立测量正式命令契约的 RabbitMQ 发布与计时后对账。
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"math"
	"os"
	"slices"
	"time"

	"github.com/gemhr/TaskMesh/internal/controller/generation"
	"github.com/gemhr/TaskMesh/internal/platform/broker"
	amqp "github.com/rabbitmq/amqp091-go"
)

type message struct {
	request broker.PublishRequest
}

func main() {
	count := flag.Int("count", 10000, "消息数量")
	window := flag.Int("window", 1, "异步在途窗口")
	syncPublish := flag.Bool("sync", false, "使用 Stage1 同步发布")
	key := flag.String("key", "round", "唯一轮次键")
	managed := flag.Bool("managed", false, "使用 WP2 恢复管理器")
	channels := flag.Int("channels", 0, "发布池 Channel 数")
	connections := flag.Int("connections", 1, "发布池 Connection 数")
	global := flag.Int("global", 128, "全局在途预算")
	flag.Parse()
	if err := run(*count, *window, *syncPublish, *key, *managed, *channels, *connections, *global); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(count, window int, syncPublish bool, key string, managed bool, channels, connections, global int) error {
	if count < 1 || count > 105000 || window < 1 || window > 512 || (syncPublish && (window != 1 || managed)) || (channels != 0 && (syncPublish || managed)) {
		return errors.New("无效的实验参数")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	conn, err := broker.Dial(ctx, 3*time.Second)
	if err != nil {
		return err
	}
	defer func() { _ = conn.CloseDeadline(time.Now().Add(3 * time.Second)) }()
	topology, err := conn.Channel()
	if err != nil {
		return err
	}
	if err = topology.Qos(128, 0, false); err != nil {
		return err
	}
	const shards = 16
	queues := make([]string, shards)
	nextByQueue := make([]int, shards)
	for i := range queues {
		queues[i], err = broker.Declare(topology, fmt.Sprintf("mq-wp1-%02d", i))
		if err != nil {
			return err
		}
		q, err := topology.QueueInspect(queues[i])
		if err != nil {
			return err
		}
		if q.Messages != 0 || q.Consumers != 0 {
			return errors.New("队列已有积压或消费者")
		}
	}
	fixture := make([]message, count)
	sizes := make([]int, count)
	hash := sha256.New()
	for i := range fixture {
		id := fmt.Sprintf("execute-%d", i+1)
		key := fmt.Sprintf("mq-wp1-%02d", i%shards)
		body, err := json.Marshal(generation.Envelope{Version: 1, Kind: "EXECUTE", MessageID: id, UnitID: int64(i + 1),
			AttemptID: int64(i + 1), ExecutorID: key, Epoch: 1, ManifestID: 1, Digest: fmt.Sprintf("%x", sha256.Sum256([]byte("wp1-fixed-manifest"))), PlanKey: i})
		if err != nil {
			return err
		}
		fixture[i] = message{broker.PublishRequest{MessageID: id, Exchange: broker.Exchange, RoutingKey: key, Body: body}}
		sizes[i] = len(body)
		hash.Write(body)
		nextByQueue[i%shards]++
	}
	var syncer *broker.Publisher
	var submit func(context.Context, broker.PublishRequest) (<-chan broker.PublishResult, error)
	var peakInFlight func() int
	var closePublisher func(context.Context) error
	var pool *broker.PublishPool
	var poolStatus broker.PoolStatus
	budget := window
	if channels != 0 {
		pool, err = broker.NewPublishPool(ctx, broker.PoolConfig{Connections: connections, Channels: channels, Window: window, GlobalWindow: global, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
		if err != nil {
			return err
		}
		budget = global
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for slices.ContainsFunc(pool.Status().Slots, func(slot broker.PoolSlotStatus) bool { return !slot.Ready }) {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		submit, closePublisher = pool.Submit, pool.Close
	} else if syncPublish {
		ch, err := conn.Channel()
		if err != nil {
			return err
		}
		syncer, err = broker.NewPublisher(ch)
		if err != nil {
			return err
		}
	} else if managed {
		manager, err := broker.NewPublisherManager(ctx, broker.RecoveryConfig{Window: window, ConfirmTimeout: 5 * time.Second, IOTimeout: 3 * time.Second})
		if err != nil {
			return err
		}
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for !manager.Status().Ready {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		submit, peakInFlight, closePublisher = manager.Submit, manager.PeakInFlight, manager.Close
	} else {
		async, err := broker.NewAsyncPublisher(ctx, conn, window, 5*time.Second)
		if err != nil {
			return err
		}
		submit, peakInFlight, closePublisher = async.Submit, async.PeakInFlight, async.Close
	}
	elapsed := make([]float64, 0, count)
	admission := make([]float64, 0, count)
	counts := map[broker.PublishStatus]int{}
	ack, nack, returned, calls := 0, 0, 0, 0
	record := func(result broker.PublishResult) {
		counts[result.Status]++
		if result.Confirmed {
			if result.Ack {
				ack++
			} else {
				nack++
			}
		}
		if result.ReturnCode != 0 {
			returned++
		}
		if result.Status == broker.Routed {
			elapsed = append(elapsed, float64(result.Latency)/float64(time.Millisecond))
		}
	}
	receipts := make([]<-chan broker.PublishResult, budget)
	started := time.Now()
	for i, msg := range fixture {
		r := msg.request
		calls++
		if syncPublish {
			now := time.Now()
			out, err := syncer.Publish(ctx, r.RoutingKey, r.MessageID, r.Body)
			result := broker.PublishResult{Status: broker.Routed, Confirmed: out.Confirmed, Ack: out.Ack, Latency: time.Since(now)}
			if out.Return != nil {
				result.ReturnCode = out.Return.ReplyCode
			}
			switch {
			case errors.Is(err, broker.ErrUnroutable):
				result.Status = broker.Unroutable
			case errors.Is(err, broker.ErrNack):
				result.Status = broker.Nacked
			case err != nil:
				result.Status = broker.Unknown
			}
			record(result)
			if err != nil {
				break
			}
			continue
		}
		if prior := receipts[i%budget]; prior != nil {
			record(<-prior)
			receipts[i%budget] = nil
		}
		now := time.Now()
		receipt, err := submit(ctx, r)
		admission = append(admission, float64(time.Since(now))/float64(time.Millisecond))
		if err != nil {
			counts[broker.NotSent]++
			break
		}
		receipts[i%budget] = receipt
	}
	for _, receipt := range receipts {
		if receipt != nil {
			record(<-receipt)
		}
	}
	finished := time.Now()
	total := finished.Sub(started)
	peak := 1
	if closePublisher != nil {
		if pool != nil {
			poolStatus = pool.Status()
			peak = poolStatus.Peak
		} else {
			peak = peakInFlight()
		}
		if err = closePublisher(ctx); err != nil {
			return err
		}
	}
	seen := make(map[string]bool, count)
	mismatched, duplicates, unexpected := 0, 0, 0
	expectedIDs := make(map[string]bool, count)
	for _, m := range fixture {
		expectedIDs[m.request.MessageID] = true
	}
	checked := 0
	peakBacklog := 0
	queueBacklogs := make([]int, len(queues))
	var auditErr error
	if counts[broker.Routed] == count {
		for i, queue := range queues {
			q, err := topology.QueueInspect(queue)
			if err != nil {
				return err
			}
			peakBacklog = max(peakBacklog, q.Messages)
			queueBacklogs[i] = q.Messages
			if q.Messages != nextByQueue[i] {
				auditErr = fmt.Errorf("队列 %s 积压 %d，预期 %d", queue, q.Messages, nextByQueue[i])
				break
			}
			tag := "audit-" + queue
			deliveries, err := topology.Consume(queue, tag, false, false, false, false, nil)
			if err != nil {
				return err
			}
			for j := 0; j < nextByQueue[i]; j++ {
				select {
				case d, ok := <-deliveries:
					if !ok {
						return errors.New("验证消费者异常关闭")
					}
					var body generation.Envelope
					err = json.Unmarshal(d.Body, &body)
					if err != nil || body.PlanKey < 0 || body.PlanKey >= count || body.PlanKey%shards != i {
						mismatched++
					} else {
						expected := fixture[body.PlanKey].request
						if d.MessageId != expected.MessageID || d.RoutingKey != expected.RoutingKey ||
							d.Exchange != expected.Exchange || d.DeliveryMode != amqp.Persistent || d.ContentType != "application/json" || !bytes.Equal(d.Body, expected.Body) {
							mismatched++
						}
					}
					if seen[d.MessageId] {
						duplicates++
					}
					if !expectedIDs[d.MessageId] {
						unexpected++
					}
					seen[d.MessageId] = true
					if err = d.Ack(false); err != nil {
						return err
					}
					checked++
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			if err = topology.Cancel(tag, false); err != nil {
				return err
			}
			q, err = topology.QueueInspect(queue)
			if err != nil {
				return err
			}
			if q.Messages != 0 {
				auditErr = fmt.Errorf("验证 ACK 后仍有 %d 条消息", q.Messages)
				break
			}
		}
	}
	missing := 0
	for id := range expectedIDs {
		if !seen[id] {
			missing++
		}
	}
	if counts[broker.Routed] != count || ack != count || nack != 0 || returned != 0 || checked != count || missing != 0 || duplicates != 0 || unexpected != 0 || mismatched != 0 {
		auditErr = errors.Join(auditErr, errors.New("发布或消费对账未完成"))
	}
	slices.Sort(sizes)
	if err = json.NewEncoder(os.Stdout).Encode(map[string]any{
		"key": key, "sync": syncPublish, "managed": managed, "window": window, "count": count, "peak_in_flight": peak, "calls": calls,
		"workers": max(1, channels), "queue_backlogs": queueBacklogs, "channels": channels, "connections": connections, "global_window": budget, "queue_capacity": 0, "pool": poolStatus,
		"publish_start": started.UTC(), "publish_end": finished.UTC(), "elapsed_seconds": total.Seconds(), "effective_per_second": float64(counts[broker.Routed]) / total.Seconds(),
		"counts": counts, "ack": ack, "nack": nack, "return": returned, "verify_received": checked, "verify_unique": len(seen),
		"verify_mismatched": mismatched, "verify_missing": missing, "verify_duplicate": duplicates, "verify_unexpected": unexpected, "verify_pass": auditErr == nil, "peak_queue_backlog_after_publish": peakBacklog,
		"confirm_ms": quantiles(elapsed), "admission_ms": quantiles(admission), "fixture_sha256": fmt.Sprintf("%x", hash.Sum(nil)),
		"body_bytes_min": sizes[0], "body_bytes_max": sizes[len(sizes)-1], "body_bytes_p50": sizes[len(sizes)/2],
		"queue_count": shards, "queue_type": "quorum", "exchange": broker.Exchange,
	}); err != nil {
		return err
	}
	return auditErr
}

func quantiles(values []float64) []float64 {
	if len(values) == 0 {
		return nil
	}
	slices.Sort(values)
	result := make([]float64, 0, 3)
	for _, p := range []float64{.50, .95, .99} {
		result = append(result, values[int(math.Ceil(p*float64(len(values))))-1])
	}
	return result
}
