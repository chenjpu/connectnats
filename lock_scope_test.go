package connectnats

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// streamProbeTimeout is the write deadline of the stalled connection, and so
// the ceiling on how long one publish can hold the stream lock here.
const streamProbeTimeout = 400 * time.Millisecond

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

// stalledStream returns a stream whose connection hands messages to a broker
// that stopped reading. A publish large enough to fill nats.go's 32 KiB write
// buffer therefore blocks in the write syscall for streamProbeTimeout.
func stalledStream(t *testing.T) *serverStream {
	t.Helper()
	clientSide, brokerSide := net.Pipe()
	handshake := make(chan error, 1)
	go func() { handshake <- silentBroker(brokerSide) }()
	conn, err := nats.Connect("nats://127.0.0.1:4222",
		nats.SetCustomDialer(dialFunc(func(string, string) (net.Conn, error) { return clientSide, nil })),
		nats.FlusherTimeout(streamProbeTimeout),
		nats.NoReconnect(),
		nats.Timeout(2*time.Second),
	)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() {
		// Closing the client end is what unblocks the broker's read.
		conn.Close()
		_ = brokerSide.Close()
		if err := <-handshake; err != nil && !strings.Contains(err.Error(), "closed") {
			t.Errorf("broker handshake: %v", err)
		}
	})
	// Only the connection and an empty option set are needed here: this probe
	// never gets as far as a frame that reads a limit.
	return &serverStream{conn: conn, opts: &options{}}
}

// holdStreamLock publishes while owning the stream lock and reports how long
// the lock was held. The publish is expected to block for streamProbeTimeout;
// locked closes once the goroutine owns the lock, before it starts writing.
func holdStreamLock(t *testing.T, stream *serverStream) (locked <-chan struct{}, held <-chan time.Duration) {
	t.Helper()
	lockEstablished := make(chan struct{})
	lockHeld := make(chan time.Duration, 1)
	frame := newFrame(frameMsg)
	payload := make([]byte, 32*1024)
	go func() {
		stream.mu.Lock()
		close(lockEstablished)
		start := time.Now()
		// The write times out (FlusherTimeout) rather than succeeding; this
		// probe is about the lock, not the publish result.
		_ = stream.publishRawLocked("connect.rpc.test.Service/Method", frame, payload)
		lockHeld <- time.Since(start)
		stream.mu.Unlock()
	}()
	return lockEstablished, lockHeld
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
	stream := stalledStream(t)
	locked, held := holdStreamLock(t, stream)
	<-locked
	// Give the publisher time to reach the blocked write before probing.
	time.Sleep(50 * time.Millisecond)
	start := time.Now()
	stream.mu.Lock()
	waited := time.Since(start)
	stream.mu.Unlock()

	blocked := <-held
	t.Logf("publish blocked %v; a concurrent Lock waited %v", blocked, waited)
	if blocked < streamProbeTimeout/2 {
		t.Fatalf("publish returned in %v, want it blocked on the socket; the probe proves nothing", blocked)
	}
	if waited < streamProbeTimeout/4 {
		t.Fatalf("Lock waited only %v while a blocked publish held it; the write may have moved out of the lock (update C6)", waited)
	}
}

// TestStalledPublishStopsTheReader proves the harm C6 names: while a publish
// owns the lock, the per-stream reader cannot even start on the frame it was
// handed, because handleInbound's first gate (late) takes the same mu. The
// reader goroutine is the only consumer of the call's queue, so a stalled peer
// stops one call instead of just one Send; the queue then fills and the call
// ends with DataLoss on the rules already covered by the queue tests.
func TestStalledPublishStopsTheReader(t *testing.T) {
	stream := stalledStream(t)
	locked, held := holdStreamLock(t, stream)
	<-locked
	// Give the publisher time to reach the blocked write before feeding it.
	time.Sleep(50 * time.Millisecond)

	// A ping is the cheapest frame to accept: it is never terminal and never
	// publishes back, so the only thing that can delay it is the lock.
	frame := newFrame(framePing)
	msg := &nats.Msg{Header: nats.Header(frame.header)}
	kept := make(chan bool, 1)
	waited := make(chan time.Duration, 1)
	go func() {
		start := time.Now()
		kept <- stream.handleInbound(msg)
		waited <- time.Since(start)
	}()

	var readWait time.Duration
	select {
	case readWait = <-waited:
	case <-time.After(5 * time.Second):
		t.Fatal("handleInbound did not return in 5s")
	}
	blocked := <-held
	if !<-kept {
		t.Fatal("handleInbound rejected a ping frame")
	}
	t.Logf("inbound frame waited %v behind a publish that held the lock for %v", readWait, blocked)
	if blocked < streamProbeTimeout/2 {
		t.Fatalf("publish returned in %v, want it blocked on the socket; the probe proves nothing", blocked)
	}
	if readWait < streamProbeTimeout/4 {
		t.Fatalf("the reader took %v while a blocked publish held the lock; reading no longer waits on mu (update C6)", readWait)
	}
}
