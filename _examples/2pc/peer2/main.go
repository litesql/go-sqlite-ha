package main

import (
	"context"
	"crypto/tls"
	"database/sql"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/litesql/go-ha"
	sqlv1 "github.com/litesql/go-ha/api/sql/v1"
	sqliteha "github.com/litesql/go-sqlite-ha"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
)

// Two Phase Commit example
func main() {
	slog.SetLogLoggerLevel(slog.LevelDebug)
	c, err := sqliteha.NewConnector("file:_examples/2pc/peer2/my.db?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&2pcPeers=http://localhost:6001&2pcTimeout=2s",
		ha.WithGrpcPort(6002),
		ha.WithName("node_two_phase_commit_2"),
		ha.WithReplicationSubscriber(ha.NewNoopSubscriber()),
		ha.WithAutoStart(true))
	if err != nil {
		panic(err)
	}
	defer c.Close()

	chErr := make(chan error)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	go checkPeerConn(ctx, "http://localhost:6001", "", chErr)
	err = <-chErr
	if err != nil {
		panic(err)
	}

	db := sql.OpenDB(c)
	defer db.Close()

	time.Sleep(250 * time.Millisecond)

	if err := execWithRetry(context.Background(), db, `
		CREATE TABLE IF NOT EXISTS users(name TEXT);
		INSERT INTO users VALUES('HA user 2PC peer2');
	`); err != nil {
		slog.Error("Failed to create table and insert data", "error", err)
	} else {
		slog.Info("Table created and data inserted successfully")
	}

	slog.Info("Press CTRL+C to exit")
	done := make(chan os.Signal, 1)
	signal.Notify(done, syscall.SIGINT, syscall.SIGTERM)
	<-done
}

func execWithRetry(ctx context.Context, db *sql.DB, query string) error {
	var err error
	for attempt := range 5 {
		if attempt > 0 {
			time.Sleep(time.Duration(150*(attempt+1)) * time.Millisecond)
		}
		_, err = db.ExecContext(ctx, query)
		if err == nil {
			return nil
		}
		slog.Debug("retrying 2PC execution after contention", "attempt", attempt+1, "error", err)
	}
	return err
}

func checkPeerConn(ctx context.Context, remote, token string, chErr chan error) {
	u, err := url.Parse(remote)
	if err != nil {
		chErr <- err
		return
	}

	var dialOpts []grpc.DialOption

	if strings.HasPrefix(remote, "http://") {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(insecure.NewCredentials()))
	} else {
		dialOpts = append(dialOpts, grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{})))
	}
	if token != "" {
		dialOpts = append(dialOpts, grpc.WithPerRPCCredentials(grpcCredentials{token: token}))
	}

	cc, err := grpc.NewClient(u.Host, dialOpts...)
	if err != nil {
		chErr <- err
		return
	}
	defer cc.Close()

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()

	for {
		slog.Debug("checking peer", "remote", remote)
		if err := pingPeer(ctx, cc); err == nil {
			chErr <- nil
			return
		}
		select {
		case <-ctx.Done():
			chErr <- ctx.Err()
			return
		case <-ticker.C:
		}
	}
}

func pingPeer(ctx context.Context, cc *grpc.ClientConn) error {
	pingCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()

	client, err := sqlv1.NewDatabaseServiceClient(cc).ChangeSet(pingCtx)
	if err != nil {
		return err
	}
	defer client.CloseSend()

	if err := client.Send(&sqlv1.ChangeSetRequest{
		Type: sqlv1.CangeSetRequestType_CHANGESET_REQUEST_TYPE_PING,
	}); err != nil {
		return err
	}

	resp, err := client.Recv()
	if err != nil {
		return err
	}
	if resp.Error != "" {
		return fmt.Errorf("ping error: %s", resp.Error)
	}
	return nil
}

type grpcCredentials struct {
	token string
}

func (c grpcCredentials) GetRequestMetadata(ctx context.Context, in ...string) (map[string]string, error) {
	return map[string]string{
		"authorization": c.token,
	}, nil
}

func (c grpcCredentials) RequireTransportSecurity() bool {
	return false
}
