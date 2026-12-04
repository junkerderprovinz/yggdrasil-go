package ipv6rwc

import (
	"encoding/binary"
	"net/url"
	"testing"
	"time"

	"github.com/junkerderprovinz/yggdrasil-go/src/address"
	"github.com/junkerderprovinz/yggdrasil-go/src/config"
	"github.com/junkerderprovinz/yggdrasil-go/src/core"
)

func connectedPair(tb testing.TB) (a, b *ReadWriteCloser) {
	tb.Helper()
	cfgA, cfgB := config.GenerateConfig(), config.GenerateConfig()
	if err := cfgA.GenerateSelfSignedCertificate(); err != nil {
		tb.Fatal(err)
	}
	if err := cfgB.GenerateSelfSignedCertificate(); err != nil {
		tb.Fatal(err)
	}
	coreA, err := core.New(cfgA.Certificate, nil, core.PeerQueueSize(4<<20))
	if err != nil {
		tb.Fatal(err)
	}
	coreB, err := core.New(cfgB.Certificate, nil, core.PeerQueueSize(4<<20))
	if err != nil {
		tb.Fatal(err)
	}
	listenURL, _ := url.Parse("tcp://localhost:0")
	l, err := coreA.Listen(listenURL, "")
	if err != nil {
		tb.Fatal(err)
	}
	peerURL, _ := url.Parse("tcp://" + l.Addr().String())
	if err := coreB.CallPeer(peerURL, ""); err != nil {
		tb.Fatal(err)
	}
	a, b = NewReadWriteCloser(coreA), NewReadWriteCloser(coreB)
	a.SetMTU(a.MaxMTU())
	b.SetMTU(b.MaxMTU())
	tb.Cleanup(func() {
		_ = a.Close()
		_ = b.Close()
	})
	return a, b
}

// drain keeps a node reading, which is what carries its session handshakes.
func drain(rwc *ReadWriteCloser) {
	buf := make([]byte, 65535)
	for {
		if _, err := rwc.Read(buf); err != nil {
			return
		}
	}
}

func ipv6Packet(src, dst address.Address, size int) []byte {
	p := make([]byte, size)
	p[0] = 0x60
	binary.BigEndian.PutUint16(p[4:6], uint16(size-40))
	p[6] = 59 // no next header
	p[7] = 64
	copy(p[8:24], src[:])
	copy(p[24:40], dst[:])
	return p
}

func TestPacketsArriveBetweenTwoNodes(t *testing.T) {
	a, b := connectedPair(t)
	pkt := ipv6Packet(b.Address(), a.Address(), 1500)
	go drain(b)
	got := make(chan int, 1)
	go func() {
		buf := make([]byte, 65535)
		n, err := a.Read(buf)
		if err == nil {
			got <- n
		}
	}()
	deadline := time.After(15 * time.Second)
	for {
		if _, err := b.Write(pkt); err != nil {
			t.Fatal(err)
		}
		select {
		case n := <-got:
			if n != len(pkt) {
				t.Fatalf("read %d bytes, want %d", n, len(pkt))
			}
			return
		case <-time.After(200 * time.Millisecond):
		case <-deadline:
			t.Fatal("no packet arrived")
		}
	}
}

func BenchmarkReadLargePackets(b *testing.B) {
	ra, rb := connectedPair(b)
	pkt := ipv6Packet(rb.Address(), ra.Address(), 65000)
	go drain(rb)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := rb.Write(pkt); err != nil {
				return
			}
		}
	}()
	buf := make([]byte, 65535)
	if _, err := ra.Read(buf); err != nil {
		b.Fatal(err)
	}
	if _, err := ra.Write(ipv6Packet(ra.Address(), rb.Address(), 60)); err != nil {
		b.Fatal(err)
	}
	b.SetBytes(int64(len(pkt)))
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := ra.Read(buf); err != nil {
			b.Fatal(err)
		}
	}
}
