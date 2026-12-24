package banio

import (
	"encoding/binary"
	"net"
	"testing"
)

// A connection lost inside a frame is dialed again, not reported to the subscriber as the end of its feed.
func TestBanConnReconnectsAfterAReadFailsInAFrame(t *testing.T) {
	first, firstPeer := net.Pipe()
	second, secondPeer := net.Pipe()
	defer secondPeer.Close()
	conn := &BanConn{Conn: first, DoConnect: func(c *BanConn) {
		c.lockConnect.Lock()
		c.Conn = second
		c.lockConnect.Unlock()
	}}
	frame := func(peer net.Conn, size int, body string) {
		head := make([]byte, 4)
		binary.LittleEndian.PutUint32(head, uint32(size))
		_, _ = peer.Write(head)
		_, _ = peer.Write([]byte(body))
	}
	go func() {
		frame(firstPeer, 8, "half")
		_ = firstPeer.Close()
		frame(secondPeer, 5, "whole")
	}()
	got, err := conn.Read()
	if err != nil || string(got) != "whole" {
		t.Fatalf("%q, %v", got, err)
	}
}
