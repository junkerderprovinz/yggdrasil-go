package core

import (
	"net/url"
	"testing"
	"time"

	"github.com/junkerderprovinz/yggdrasil-go/src/config"
)

func TestPeerQueueSizeKeepsPacketsAReaderHasNotTakenYet(t *testing.T) {
	const (
		packetSize = 60 << 10
		packets    = 32
	)
	cfgA, cfgB := config.GenerateConfig(), config.GenerateConfig()
	require_NoError(t, cfgA.GenerateSelfSignedCertificate())
	require_NoError(t, cfgB.GenerateSelfSignedCertificate())
	nodeA, err := New(cfgA.Certificate, nil, PeerQueueSize(4<<20))
	require_NoError(t, err)
	defer nodeA.Stop()
	nodeB, err := New(cfgB.Certificate, nil, PeerQueueSize(4<<20))
	require_NoError(t, err)
	defer nodeB.Stop()

	listenURL, _ := url.Parse("tcp://localhost:0")
	listener, err := nodeA.Listen(listenURL, "")
	require_NoError(t, err)
	peerURL, _ := url.Parse("tcp://" + listener.Addr().String())
	require_NoError(t, nodeB.CallPeer(peerURL, ""))
	go func() {
		// Session handshakes reach the encryption layer only through ReadFrom.
		buf := make([]byte, 65535)
		for {
			if _, _, err := nodeB.ReadFrom(buf); err != nil {
				return
			}
		}
	}()
	got := make(chan int, packets+64)
	ready := make(chan struct{})
	go func() {
		buf := make([]byte, 65535)
		n, _, err := nodeA.ReadFrom(buf)
		if err != nil {
			return
		}
		got <- n
		<-ready
		for {
			n, _, err := nodeA.ReadFrom(buf)
			if err != nil {
				return
			}
			got <- n
		}
	}()
	if !WaitConnected(nodeA, nodeB) {
		t.Fatal("nodes did not connect")
	}

	addr := nodeA.LocalAddr()
	deadline := time.After(10 * time.Second)
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
probe:
	for {
		if _, err := nodeB.WriteTo(make([]byte, 1500), addr); err != nil {
			t.Fatal(err)
		}
		select {
		case <-got:
			break probe
		case <-tick.C:
		case <-deadline:
			t.Fatal("no session between the nodes")
		}
	}

	msg := make([]byte, packetSize)
	for range packets {
		if _, err := nodeB.WriteTo(msg, addr); err != nil {
			t.Fatal(err)
		}
		time.Sleep(2 * time.Millisecond)
	}
	time.Sleep(500 * time.Millisecond)
	close(ready)

	count := 0
	timeout := time.After(2 * time.Second)
	for {
		select {
		case n := <-got:
			if n == packetSize {
				count++
			}
		case <-timeout:
			if count != packets {
				t.Fatalf("reader got %d of %d packets", count, packets)
			}
			return
		}
	}
}
