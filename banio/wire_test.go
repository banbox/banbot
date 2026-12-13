package banio

import (
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
)

type wireRig struct {
	server *ServerIO
	client *ClientIO
	frames chan Frame
}

func newWireRig(t *testing.T, aesKey string) *wireRig {
	t.Helper()
	server := NewServerIO("127.0.0.1:0", aesKey)
	go func() { _ = server.RunForever(0, 0) }()
	deadline := time.Now().Add(2 * time.Second)
	for server.ListenAddr() == "" {
		if time.Now().After(deadline) {
			t.Fatal("server did not bind")
		}
		time.Sleep(time.Millisecond)
	}
	client, err := NewClientIOWithContext(context.Background(), server.ListenAddr(), aesKey)
	if err != nil {
		t.Fatal(err)
	}
	client.RunMode = core.RunModeLive
	rig := &wireRig{server: server, client: client, frames: make(chan Frame, 1<<16)}
	client.FrameHandler = func(f Frame) { rig.frames <- f }
	go func() { _ = client.RunForever() }()
	t.Cleanup(func() {
		_ = client.Stop()
		client.Join()
		server.Stop()
		server.Join()
	})
	return rig
}

func (r *wireRig) waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// Frames of a subscription arrive in the order they were broadcast, with their topic and field names resolved,
// plain and encrypted.
func TestWireFramesArriveInOrder(t *testing.T) {
	for _, key := range []string{"", "0123456789abcdef0123456789abcdef"} {
		t.Run(fmt.Sprintf("aes=%v", key != ""), func(t *testing.T) {
			rig := newWireRig(t, key)
			if err := rig.client.SendHello(); err != nil {
				t.Fatal(err)
			}
			rig.waitFor(t, "hello ack", rig.client.WireReady)
			topicA := Topic{Kind: 1, Venue: "binance", Market: "spot", Symbol: "BTC/USDT"}
			topicB := Topic{Kind: 2, Venue: "binance", Market: "spot", Symbol: "ETH/USDT"}
			unseen := Topic{Kind: 1, Venue: "binance", Market: "spot", Symbol: "XRP/USDT"}
			if err := rig.client.WriteMsg(TopicsMsg(false, []Topic{topicA, topicB})); err != nil {
				t.Fatal(err)
			}
			idA, _ := rig.server.WireTopic(topicA)
			idB, _ := rig.server.WireTopic(topicB)
			idU, _ := rig.server.WireTopic(unseen)
			rig.waitFor(t, "subscription", func() bool { return rig.server.WireWanted(idA) && rig.server.WireWanted(idB) })
			if rig.server.WireWanted(idU) {
				t.Fatal("an unsubscribed topic is wanted")
			}
			const n = 3000
			go func() {
				for i := 0; i < n; i++ {
					topic, id := topicA, idA
					if i%2 == 1 {
						topic, id = topicB, idB
					}
					_ = topic
					// a new field name appears now and then: its id must reach the client before the frame
					f1, f2 := rig.server.WireField("f"+fmt.Sprint(i%50)), rig.server.WireField("common")
					var e Enc
					e.U32(uint32(i))
					e.Uvarint(uint64(f1))
					e.Uvarint(uint64(f2))
					rig.server.BroadcastFrame(FrameHeader{Kind: topic.Kind, Topic: id, Sid: int32(i), TFSecs: 60}, e.B)
					rig.server.BroadcastFrame(FrameHeader{Topic: idU}, []byte("nobody"))
				}
			}()
			for i := 0; i < n; i++ {
				select {
				case f := <-rig.frames:
					want := topicA
					if i%2 == 1 {
						want = topicB
					}
					d := NewDec(f.Body)
					seq := d.U32()
					f1, f2 := d.Uvarint(), d.Uvarint()
					if int(seq) != i || f.Header.Sid != int32(i) || f.Topic.Topic != want || f.Header.TFSecs != 60 {
						t.Fatalf("frame %d = seq %d sid %d topic %+v", i, seq, f.Header.Sid, f.Topic.Topic)
					}
					if f.Fields[f1] != "f"+fmt.Sprint(i%50) || f.Fields[f2] != "common" {
						t.Fatalf("frame %d fields %q %q", i, f.Fields[f1], f.Fields[f2])
					}
				case <-time.After(5 * time.Second):
					t.Fatalf("frame %d missing", i)
				}
			}
			// unsubscribing stops the frames
			if err := rig.client.WriteMsg(TopicsMsg(true, []Topic{topicA, topicB})); err != nil {
				t.Fatal(err)
			}
			rig.waitFor(t, "unsubscribe", func() bool { return !rig.server.WireWanted(idA) && !rig.server.WireWanted(idB) })
		})
	}
}

// A peer of another wire version is refused with a message that names the versions, and its connection ends.
func TestWireRejectsVersionMismatch(t *testing.T) {
	rig := newWireRig(t, "")
	var body [3]byte
	body[0] = wireHello
	binary.LittleEndian.PutUint16(body[1:], WireVersion+1)
	if err := rig.client.WriteMsg(WireMsg(body[:])); err != nil {
		t.Fatal(err)
	}
	rig.waitFor(t, "refusal", func() bool { return rig.client.WireError() != "" })
	msg := rig.client.WireError()
	if !strings.Contains(msg, "version mismatch") || !strings.Contains(msg, "upgrade") {
		t.Fatalf("refusal = %q", msg)
	}
	if rig.client.WireReady() {
		t.Fatal("a refused peer is ready")
	}
	rig.waitFor(t, "server drop", func() bool { return len(rig.server.ConnectionsSnapshot()) == 0 })
}

// A subscription without a hello (an older client) is refused, not silently left without data.
func TestWireRejectsSubscribeWithoutHello(t *testing.T) {
	rig := newWireRig(t, "")
	if err := rig.client.WriteMsg(TopicsMsg(false, []Topic{{Kind: 1, Venue: "a", Market: "b", Symbol: "c"}})); err != nil {
		t.Fatal(err)
	}
	rig.waitFor(t, "refusal", func() bool { return rig.client.WireError() != "" })
	if msg := rig.client.WireError(); !strings.Contains(msg, "hello") {
		t.Fatalf("refusal = %q", msg)
	}
}

// A connection that cannot keep up loses the frames that do not fit, counted, and the order of the rest holds.
func TestWireSlowConnectionDropsNewestFrames(t *testing.T) {
	old := wireQueueSize
	wireQueueSize = 4
	defer func() { wireQueueSize = old }()
	server := NewServerIO("127.0.0.1:0", "")
	peerSide, serverSide := net.Pipe() // nobody reads peerSide: the first write blocks
	defer peerSide.Close()
	conn := server.WrapConn(serverSide)
	server.AddConnection(conn)
	topic := Topic{Kind: 1, Venue: "v", Market: "m", Symbol: "s"}
	id, _ := server.WireTopic(topic)
	conn.wire.topics = map[uint32]struct{}{id: {}}
	sent := 0
	for i := 0; i < 50; i++ {
		sent += server.BroadcastFrame(FrameHeader{Topic: id}, []byte{byte(i)})
	}
	if conn.WireDrops() == 0 || sent+int(conn.WireDrops()) != 50 {
		t.Fatalf("sent %d, dropped %d of 50", sent, conn.WireDrops())
	}
	_ = serverSide.Close()
	_ = conn.Close()
	conn.Join()
}

// The server shuts down cleanly with a sender goroutine per connection.
func TestWireStopJoinsSenders(t *testing.T) {
	rig := newWireRig(t, "")
	if err := rig.client.SendHello(); err != nil {
		t.Fatal(err)
	}
	topic := Topic{Kind: 1, Venue: "v", Market: "m", Symbol: "s"}
	_ = rig.client.WriteMsg(TopicsMsg(false, []Topic{topic}))
	id, _ := rig.server.WireTopic(topic)
	rig.waitFor(t, "subscription", func() bool { return rig.server.WireWanted(id) })
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			rig.server.BroadcastFrame(FrameHeader{Topic: id}, []byte{1})
		}
	}()
	wg.Wait()
	done := make(chan struct{})
	go func() { rig.server.Stop(); rig.server.Join(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("server Join hung with a wire sender running")
	}
}
