package connectnats

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// dialFunc adapts a plain function to nats.CustomDialer.
type dialFunc func(network, address string) (net.Conn, error)

func (f dialFunc) Dial(network, address string) (net.Conn, error) {
	return f(network, address)
}

// silentBroker answers the NATS handshake and then stops reading. Both ends of
// the connection are a net.Pipe, so every later write from the client blocks
// until its write deadline instead of landing in a kernel buffer.
func silentBroker(conn net.Conn) error {
	info := `INFO {"server_id":"scope","version":"2.11.0","proto":1,"host":"127.0.0.1","port":4222,"max_payload":1048576,"headers":true}` + "\r\n"
	if _, err := conn.Write([]byte(info)); err != nil {
		return err
	}
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if strings.HasPrefix(line, "PING") {
			_, err := conn.Write([]byte("PONG\r\n"))
			return err
		}
	}
}

// TestPublishHoldsStreamLockAcrossSocketWrite characterizes C6: publishing a
// response can leave the process while the stream lock is held.
//
// nats.go appends a message to its 32 KiB write buffer and, once the buffer is
// full, writes to the socket from inside PublishMsg. A response at or above
// that size therefore blocks in the caller's write syscall, and here the
// caller is sendLocked, which holds mu. With the default FlusherTimeout of one
// minute, a stalled socket can hold mu for that long; Receive, Close, and the
// metrics snapshot on that stream wait for it.
//
// The test fails if publishing stops holding the lock: the probe acquires mu
// immediately and reports a wait near zero. Fixing C6 therefore requires
// turning this test around, not deleting it.
func TestPublishHoldsStreamLockAcrossSocketWrite(t *testing.T) {
	clientSide, brokerSide := net.Pipe()
	handshake := make(chan error, 1)
	go func() { handshake <- silentBroker(brokerSide) }()
	conn, err := nats.Connect("nats://127.0.0.1:4222",
		nats.SetCustomDialer(dialFunc(func(string, string) (net.Conn, error) { return clientSide, nil })),
		nats.FlusherTimeout(400*time.Millisecond),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		conn.Close()
		_ = brokerSide.Close()
	})

	// A fresh stream with only the connection set is enough: publishRawLocked
	// reads endSent, conn, and the activity clock, all valid at their zero
	// values.
	stream := &serverStream{conn: conn}
	frame := newFrame(frameMsg)
	payload := make([]byte, 32*1024)

	locked := make(chan struct{})
	published := make(chan time.Duration, 1)
	go func() {
		stream.mu.Lock()
		close(locked)
		start := time.Now()
		// The write times out (FlusherTimeout) rather than succeeding; this
		// test is about how long the lock is held, not the publish result.
		_ = stream.publishRawLocked("connect.rpc.test.Service/Method", frame, payload)
		published <- time.Since(start)
		stream.mu.Unlock()
	}()

	<-locked
	// Give the publisher time to reach the blocked write before probing.
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	stream.mu.Lock()
	waited := time.Since(start)
	stream.mu.Unlock()

	blocked := <-published
	if err := <-handshake; err != nil && !strings.Contains(err.Error(), "closed") {
		t.Fatalf("broker handshake: %v", err)
	}
	t.Logf("publish blocked %v; a concurrent Lock waited %v", blocked, waited)
	if blocked < 200*time.Millisecond {
		t.Fatalf("publish returned in %v, want it blocked on the socket; the probe proves nothing", blocked)
	}
	if waited < 100*time.Millisecond {
		t.Fatalf("Lock waited only %v while a blocked publish held it; the write may have moved out of the lock (update C6)", waited)
	}
}
