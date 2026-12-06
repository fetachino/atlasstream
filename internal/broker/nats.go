package broker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"

	"github.com/fetachino/atlasstream/internal/config"
)

// NATS owns the JetStream connection shared by the API and the engine.
type NATS struct {
	conn      *nats.Conn
	js        jetstream.JetStream
	cfg       config.NATS
	log       *slog.Logger
	stream    string
	dlqStream string
}

// Connect establishes the NATS connection and ensures both streams exist.
func Connect(ctx context.Context, cfg config.NATS, log *slog.Logger) (*NATS, error) {
	opts := []nats.Option{
		nats.Name("atlasstream"),
		nats.Timeout(cfg.ConnectWait),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(2 * time.Second),
		nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
			if err != nil && log != nil {
				log.Warn("nats disconnected", "error", err.Error())
			}
		}),
		nats.ReconnectHandler(func(nc *nats.Conn) {
			if log != nil {
				log.Info("nats reconnected", "url", nc.ConnectedUrl())
			}
		}),
		nats.ErrorHandler(func(_ *nats.Conn, sub *nats.Subscription, err error) {
			if log != nil {
				subject := ""
				if sub != nil {
					subject = sub.Subject
				}
				log.Warn("nats async error", "subject", subject, "error", err.Error())
			}
		}),
	}
	nc, err := nats.Connect(cfg.URL, opts...)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, fmt.Errorf("create JetStream context: %w", err)
	}
	b := &NATS{conn: nc, js: js, cfg: cfg, log: log, stream: cfg.Stream, dlqStream: cfg.DLQStream}
	if err := b.ensureStreams(ctx); err != nil {
		nc.Close()
		return nil, err
	}
	return b, nil
}

func (n *NATS) ensureStreams(ctx context.Context) error {
	if err := n.ensureStream(ctx, n.stream, n.cfg.SubjectPrefix+".raw.>"); err != nil {
		return err
	}
	if err := n.ensureStream(ctx, n.dlqStream, n.cfg.SubjectPrefix+".dlq.>"); err != nil {
		return err
	}
	return nil
}

func (n *NATS) ensureStream(ctx context.Context, name, subject string) error {
	stream, err := n.js.Stream(ctx, name)
	if err == nil {
		return validateStreamSubjects(ctx, stream, name, subject)
	}
	if !errors.Is(err, jetstream.ErrStreamNotFound) {
		return fmt.Errorf("look up stream %s: %w", name, err)
	}
	stream, err = n.js.CreateStream(ctx, jetstream.StreamConfig{
		Name:        name,
		Description: "AtlasStream " + name,
		Subjects:    []string{subject},
		Retention:   jetstream.LimitsPolicy,
		MaxAge:      n.cfg.MaxAge,
		MaxBytes:    n.cfg.MaxBytes,
		Duplicates:  n.cfg.Duplicates,
		Discard:     jetstream.DiscardOld,
		Storage:     jetstream.FileStorage,
	})
	if errors.Is(err, jetstream.ErrStreamNameAlreadyInUse) {
		// Another replica created the stream between our lookup and create.
		// Adopt it only if it has the subject layout this service expects.
		stream, err = n.js.Stream(ctx, name)
		if err == nil {
			return validateStreamSubjects(ctx, stream, name, subject)
		}
	}
	if err != nil {
		return fmt.Errorf("create stream %s: %w", name, err)
	}
	if n.log != nil {
		n.log.Info("jetstream stream created", "stream", name, "subject", subject)
	}
	return nil
}

func validateStreamSubjects(ctx context.Context, stream jetstream.Stream, name, want string) error {
	if stream == nil {
		return fmt.Errorf("stream %s is unavailable", name)
	}
	info, err := stream.Info(ctx)
	if err != nil {
		return fmt.Errorf("inspect stream %s: %w", name, err)
	}
	return validateSubjects(name, info.Config.Subjects, want)
}

func validateSubjects(name string, subjects []string, want string) error {
	for _, subject := range subjects {
		if subject == want {
			return nil
		}
	}
	return fmt.Errorf("stream %s has subjects %v, want %s", name, subjects, want)
}

// Close closes the NATS connection.
func (n *NATS) Close() {
	if n.conn != nil {
		n.conn.Close()
	}
}

// Publisher returns a publisher bound to this connection.
func (n *NATS) Publisher() Publisher {
	return &natsPublisher{nats: n}
}

type natsPublisher struct {
	nats *NATS
}

func (p *natsPublisher) Publish(ctx context.Context, subject string, payload []byte, opts PublishOptions) error {
	msg := &nats.Msg{Subject: subject, Data: payload, Header: nats.Header{}}
	if opts.MsgID != "" {
		msg.Header.Set(nats.MsgIdHdr, opts.MsgID)
	}
	for key, value := range opts.Headers {
		msg.Header.Set(key, value)
	}
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(msg.Header))
	if _, err := p.nats.js.PublishMsg(ctx, msg); err != nil {
		return fmt.Errorf("publish to %s: %w", subject, err)
	}
	return nil
}

// ConsumerOptions configures the durable pull consumer.
type ConsumerOptions struct {
	Durable       string
	FilterSubject string
	AckWait       time.Duration
	MaxAckPending int
}

// NewConsumer creates or updates the durable pull consumer. MaxDeliver is
// unlimited on the server: retry limits and dead-lettering are application
// decisions, which keeps observable behavior in one place.
func (n *NATS) NewConsumer(ctx context.Context, opts ConsumerOptions) (Consumer, error) {
	if opts.FilterSubject == "" {
		opts.FilterSubject = n.cfg.SubjectPrefix + ".raw.>"
	}
	consumer, err := n.js.CreateOrUpdateConsumer(ctx, n.stream, jetstream.ConsumerConfig{
		Name:          opts.Durable,
		Durable:       opts.Durable,
		Description:   "AtlasStream event processor",
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       opts.AckWait,
		MaxDeliver:    -1,
		MaxAckPending: opts.MaxAckPending,
		FilterSubject: opts.FilterSubject,
		DeliverPolicy: jetstream.DeliverAllPolicy,
		ReplayPolicy:  jetstream.ReplayInstantPolicy,
	})
	if err != nil {
		return nil, fmt.Errorf("create consumer %s: %w", opts.Durable, err)
	}
	return &natsConsumer{nats: n, consumer: consumer}, nil
}

type natsConsumer struct {
	nats     *NATS
	consumer jetstream.Consumer
}

func (c *natsConsumer) Fetch(ctx context.Context, batch int, maxWait time.Duration) ([]Delivery, error) {
	msgs, err := c.consumer.Fetch(batch, jetstream.FetchMaxWait(maxWait))
	if err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, nil
		}
		return nil, fmt.Errorf("fetch messages: %w", err)
	}
	out := make([]Delivery, 0, batch)
	for msg := range msgs.Messages() {
		out = append(out, &natsDelivery{msg: msg})
	}
	if err := msgs.Error(); err != nil {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return out, nil
		}
		return out, fmt.Errorf("receive messages: %w", err)
	}
	return out, nil
}

func (c *natsConsumer) Stats(ctx context.Context) (ConsumerStats, error) {
	info, err := c.consumer.Info(ctx)
	if err != nil {
		return ConsumerStats{}, fmt.Errorf("consumer info: %w", err)
	}
	return ConsumerStats{Pending: info.NumPending, AckPending: info.NumAckPending}, nil
}

func (c *natsConsumer) Close() {
	// The consumer handle does not own a subscription; the durable consumer
	// remains on the server for the next process.
}

type natsDelivery struct {
	msg jetstream.Msg
}

func (d *natsDelivery) Subject() string { return d.msg.Subject() }

func (d *natsDelivery) Data() []byte { return d.msg.Data() }

func (d *natsDelivery) Headers() map[string]string {
	headers := d.msg.Headers()
	out := make(map[string]string, len(headers))
	for key := range headers {
		out[key] = headers.Get(key)
	}
	return out
}

func (d *natsDelivery) NumDelivered() uint64 {
	meta, err := d.msg.Metadata()
	if err != nil || meta == nil {
		return 1
	}
	return meta.NumDelivered
}

func (d *natsDelivery) Ack(ctx context.Context) error {
	if err := d.msg.Ack(); err != nil {
		return fmt.Errorf("ack message: %w", err)
	}
	return nil
}

func (d *natsDelivery) Nak(ctx context.Context, delay time.Duration) error {
	if err := d.msg.NakWithDelay(delay); err != nil {
		return fmt.Errorf("nak message: %w", err)
	}
	return nil
}

func (d *natsDelivery) Term(ctx context.Context) error {
	if err := d.msg.Term(); err != nil {
		return fmt.Errorf("term message: %w", err)
	}
	return nil
}
