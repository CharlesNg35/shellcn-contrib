package telnet

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/charlesng35/shellcn/sdk/plugin"
)

type pipeClient struct {
	io.Reader
	io.Writer
	ctx context.Context
}

func (p *pipeClient) Close() error             { return nil }
func (p *pipeClient) Context() context.Context { return p.ctx }

func TestShellBridgesKeystrokesOutputAndClampedResize(t *testing.T) {
	clientSide, server := net.Pipe()
	defer func() { _ = server.Close() }()
	sess := NewSession("telnet:23", func(context.Context, string) (telnetConn, error) {
		return newTelnetDataConn(clientSide), nil
	})
	defer func() { _ = sess.Close() }()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rc := plugin.NewRequestContext(ctx, plugin.User{}, sess, nil, url.Values{}, nil)
	done := make(chan error, 1)
	go func() { done <- shell(rc, &pipeClient{Reader: inR, Writer: outW, ctx: ctx}) }()

	if _, err := server.Write([]byte{255, 253, 31}); err != nil {
		t.Fatalf("server negotiate: %v", err)
	}
	if _, err := inW.Write(append([]byte{0}, `{"type":"resize","cols":5000,"rows":40}`...)); err != nil {
		t.Fatalf("send resize: %v", err)
	}
	if _, err := inW.Write([]byte("ls\r")); err != nil {
		t.Fatalf("send keys: %v", err)
	}

	want := [][]byte{{255, 250, 31, 0x03, 0xe8, 0, 40, 255, 240}, []byte("ls\r\n")}
	got := readUntil(t, server, want)
	for _, w := range want {
		if !bytes.Contains(got, w) {
			t.Fatalf("server received %v, want it to contain %v", got, w)
		}
	}

	go func() { _, _ = server.Write([]byte("hello")) }()
	buf := make([]byte, 5)
	if _, err := io.ReadFull(outR, buf); err != nil || string(buf) != "hello" {
		t.Fatalf("client output = %q, %v", buf, err)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("shell returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("shell did not return after the client left")
	}
}

func readUntil(t *testing.T, conn net.Conn, want [][]byte) []byte {
	t.Helper()
	var got []byte
	buf := make([]byte, 256)
	deadline := time.Now().Add(2 * time.Second)
	_ = conn.SetReadDeadline(deadline)
	for {
		complete := true
		for _, w := range want {
			if !bytes.Contains(got, w) {
				complete = false
			}
		}
		if complete {
			return got
		}
		n, err := conn.Read(buf)
		got = append(got, buf[:n]...)
		if err != nil {
			t.Fatalf("server read: %v (got %v)", err, got)
		}
	}
}
