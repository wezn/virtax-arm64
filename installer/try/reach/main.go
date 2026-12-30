// Command reach is hosts-proof's own server and caller for the network checks of a single node: whether a machine
// is answered the way it called, through a public port or directly, from the same source port, and whether it
// reaches its own public port. Each caller prints one line and exits 0 only when it was answered.
//
//	reach serve PORT                     TCP and UDP on PORT of every address: a connection is told
//	                                     "seen ADDRESS:PORT" (its caller as seen here), then answers "echo X" with X,
//	                                     "take N" with the sha256 of the N bytes that follow, and "give N" with the N
//	                                     bytes of stream N; a datagram is answered "seen ADDRESS:PORT"
//	reach tcp FROM TO                    connects from source port FROM (0: any) to TO and exchanges a line:
//	                                     "answered from=TO seen=CALLER us=US" (US: microseconds from the connect to "seen")
//	reach udp FROM TO                    sends a datagram from FROM to TO: "answered from=WHO seen=CALLER us=US",
//	                                     WHO being where the answer came from
//	reach late FROM PUBLIC DIRECT MARK   a call to PUBLIC from FROM, closed; a call to DIRECT from FROM, kept; a
//	                                     late segment of the first, carrying MARK, sent by hand; then a line on the
//	                                     second: "answered us=US" when it is still answered
//	reach watch PORT MARK SECONDS        waits for a TCP segment to PORT carrying MARK: "seen from=ADDRESS:PORT"
//	reach bulk TO BYTES                  BYTES up and BYTES down through one connection to TO, each compared by
//	                                     its sha256: "same seconds=S"
//
// Every wait for an answer is 2 s. The standard library only: hosts-proof builds it from this source on its own
// computer, nothing fetched, and writes it into the machines.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

const wait = 2 * time.Second

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	args := os.Args[2:]
	var err error
	switch os.Args[1] {
	case "serve":
		need(args, 1)
		err = serve(port(args[0]))
	case "tcp":
		need(args, 2)
		err = callTCP(port(args[0]), args[1])
	case "udp":
		need(args, 2)
		err = callUDP(port(args[0]), args[1])
	case "late":
		need(args, 4)
		err = late(port(args[0]), args[1], args[2], args[3])
	case "watch":
		need(args, 3)
		seconds, parsed := strconv.Atoi(args[2])
		if parsed != nil {
			usage()
		}
		err = watch(port(args[0]), args[1], time.Duration(seconds)*time.Second)
	case "bulk":
		need(args, 2)
		n, parsed := strconv.Atoi(args[1])
		if parsed != nil || n < 0 {
			usage()
		}
		err = bulk(args[0], n)
	default:
		usage()
	}
	if err != nil {
		fmt.Println("unanswered:", err)
		os.Exit(1)
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: reach serve PORT | tcp FROM TO | udp FROM TO | late FROM PUBLIC DIRECT MARK | watch PORT MARK SECONDS | bulk TO BYTES")
	os.Exit(2)
}

func need(args []string, n int) {
	if len(args) != n {
		usage()
	}
}

func port(said string) int {
	n, err := strconv.Atoi(said)
	if err != nil || n < 0 || n > 65535 {
		usage()
	}
	return n
}

// reuse lets a source port be bound again while an earlier connection from it waits out its close.
func reuse(_, _ string, raw syscall.RawConn) error {
	var set error
	err := raw.Control(func(fd uintptr) {
		set = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1)
	})
	if err != nil {
		return err
	}
	return set
}

// ---- the server ----

func serve(p int) error {
	listen := net.ListenConfig{Control: reuse}
	tcp, err := listen.Listen(context.Background(), "tcp4", fmt.Sprintf(":%d", p))
	if err != nil {
		return err
	}
	udp, err := listen.ListenPacket(context.Background(), "udp4", fmt.Sprintf(":%d", p))
	if err != nil {
		return err
	}
	go func() {
		buffer := make([]byte, 1500)
		for {
			_, from, err := udp.ReadFrom(buffer)
			if err != nil {
				continue
			}
			_, _ = udp.WriteTo([]byte("seen "+from.String()), from)
		}
	}()
	for {
		conn, err := tcp.Accept()
		if err != nil {
			continue
		}
		go converse(conn)
	}
}

func converse(conn net.Conn) {
	defer conn.Close()
	if _, err := fmt.Fprintf(conn, "seen %s\n", conn.RemoteAddr()); err != nil {
		return
	}
	reader := bufio.NewReader(conn)
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return
		}
		word, rest, _ := strings.Cut(strings.TrimSpace(line), " ")
		switch word {
		case "echo":
			_, err = fmt.Fprintf(conn, "%s\n", rest)
		case "take":
			n, parsed := strconv.Atoi(rest)
			if parsed != nil || n < 0 {
				return
			}
			sum := sha256.New()
			if _, err = io.CopyN(sum, reader, int64(n)); err == nil {
				_, err = fmt.Fprintf(conn, "%s\n", hex.EncodeToString(sum.Sum(nil)))
			}
		case "give":
			n, parsed := strconv.Atoi(rest)
			if parsed != nil || n < 0 {
				return
			}
			_, err = io.CopyN(conn, stream(n), int64(n))
		default:
			return
		}
		if err != nil {
			return
		}
	}
}

// stream is the same bytes for the same n at both ends.
func stream(n int) io.Reader {
	return rand.New(rand.NewSource(int64(n)))
}

// ---- the callers ----

// call connects from source port from to to and reads "seen": the connection, its reader, what it was seen as,
// and how long from the connect to "seen".
func call(from int, to string) (net.Conn, *bufio.Reader, string, time.Duration, error) {
	dialer := net.Dialer{Timeout: wait, LocalAddr: &net.TCPAddr{Port: from}, Control: reuse}
	began := time.Now()
	conn, err := dialer.Dial("tcp4", to)
	if err != nil {
		return nil, nil, "", 0, err
	}
	reader := bufio.NewReader(conn)
	_ = conn.SetDeadline(time.Now().Add(wait))
	line, err := reader.ReadString('\n')
	if err != nil {
		conn.Close()
		return nil, nil, "", 0, fmt.Errorf("connected to %s, then no word: %w", to, err)
	}
	seen, ok := strings.CutPrefix(strings.TrimSpace(line), "seen ")
	if !ok {
		conn.Close()
		return nil, nil, "", 0, fmt.Errorf("connected to %s, then %q", to, line)
	}
	return conn, reader, seen, time.Since(began), nil
}

func echo(conn net.Conn, reader *bufio.Reader, word string) error {
	_ = conn.SetDeadline(time.Now().Add(wait))
	if _, err := fmt.Fprintf(conn, "echo %s\n", word); err != nil {
		return err
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("no echo: %w", err)
	}
	if strings.TrimSpace(line) != word {
		return fmt.Errorf("echoed %q", line)
	}
	return nil
}

func callTCP(from int, to string) error {
	conn, reader, seen, took, err := call(from, to)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := echo(conn, reader, "ok"); err != nil {
		return err
	}
	fmt.Printf("answered from=%s seen=%s us=%d\n", conn.RemoteAddr(), seen, took.Microseconds())
	return nil
}

func callUDP(from int, to string) error {
	target, err := net.ResolveUDPAddr("udp4", to)
	if err != nil {
		return err
	}
	listen := net.ListenConfig{Control: reuse}
	conn, err := listen.ListenPacket(context.Background(), "udp4", fmt.Sprintf(":%d", from))
	if err != nil {
		return err
	}
	defer conn.Close()
	began := time.Now()
	if _, err := conn.WriteTo([]byte("hello"), target); err != nil {
		return err
	}
	_ = conn.SetDeadline(time.Now().Add(wait))
	buffer := make([]byte, 1500)
	n, who, err := conn.ReadFrom(buffer)
	if err != nil {
		return fmt.Errorf("no datagram back from %s: %w", to, err)
	}
	seen, ok := strings.CutPrefix(string(buffer[:n]), "seen ")
	if !ok {
		return fmt.Errorf("%s answered %q", who, buffer[:n])
	}
	fmt.Printf("answered from=%s seen=%s us=%d\n", who, seen, time.Since(began).Microseconds())
	return nil
}

// late: the public call from from, closed by this end; the direct call from the same port; a segment of the first
// connection after its close, carrying mark, sent by hand as it would arrive late; and the direct call still
// answered after it.
func late(from int, public, direct, mark string) error {
	if from == 0 {
		return errors.New("late needs a source port of its own")
	}
	conn, reader, _, _, err := call(from, public)
	if err != nil {
		return fmt.Errorf("the public call: %w", err)
	}
	if err := echo(conn, reader, "ok"); err != nil {
		conn.Close()
		return fmt.Errorf("the public call: %w", err)
	}
	conn.Close()
	conn, reader, _, _, err = call(from, direct)
	if err != nil {
		return fmt.Errorf("the direct call after the public one: %w", err)
	}
	defer conn.Close()
	here := conn.LocalAddr().(*net.TCPAddr).IP.To4()
	to, err := net.ResolveTCPAddr("tcp4", public)
	if err != nil {
		return err
	}
	if err := segment(here, from, to.IP.To4(), to.Port, []byte(mark)); err != nil {
		return fmt.Errorf("the late segment is not sent: %w", err)
	}
	time.Sleep(300 * time.Millisecond)
	began := time.Now()
	if err := echo(conn, reader, "after"); err != nil {
		return fmt.Errorf("the direct call after the late segment: %w", err)
	}
	fmt.Printf("answered us=%d\n", time.Since(began).Microseconds())
	return nil
}

// segment sends one TCP segment from (source, sport) to (target, dport), ACK and PSH with payload, through a raw
// socket: the kernel here keeps no connection for it, as for a segment of a connection already closed.
func segment(source net.IP, sport int, target net.IP, dport int, payload []byte) error {
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_RAW, syscall.IPPROTO_RAW)
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	tcp := make([]byte, 20+len(payload))
	binary.BigEndian.PutUint16(tcp[0:], uint16(sport))
	binary.BigEndian.PutUint16(tcp[2:], uint16(dport))
	binary.BigEndian.PutUint32(tcp[4:], rand.Uint32())
	binary.BigEndian.PutUint32(tcp[8:], rand.Uint32())
	tcp[12] = 5 << 4
	tcp[13] = 0x18
	binary.BigEndian.PutUint16(tcp[14:], 65535)
	copy(tcp[20:], payload)
	pseudo := make([]byte, 0, 12+len(tcp))
	pseudo = append(pseudo, source...)
	pseudo = append(pseudo, target...)
	pseudo = append(pseudo, 0, syscall.IPPROTO_TCP)
	pseudo = binary.BigEndian.AppendUint16(pseudo, uint16(len(tcp)))
	pseudo = append(pseudo, tcp...)
	binary.BigEndian.PutUint16(tcp[16:], checksum(pseudo))
	ip := make([]byte, 20, 20+len(tcp))
	ip[0] = 0x45
	binary.BigEndian.PutUint16(ip[2:], uint16(20+len(tcp)))
	binary.BigEndian.PutUint16(ip[4:], uint16(rand.Uint32()))
	binary.BigEndian.PutUint16(ip[6:], 0x4000)
	ip[8] = 64
	ip[9] = syscall.IPPROTO_TCP
	copy(ip[12:], source)
	copy(ip[16:], target)
	binary.BigEndian.PutUint16(ip[10:], checksum(ip))
	var to syscall.SockaddrInet4
	copy(to.Addr[:], target)
	return syscall.Sendto(fd, append(ip, tcp...), 0, &to)
}

func checksum(b []byte) uint16 {
	var sum uint32
	for i := 0; i+1 < len(b); i += 2 {
		sum += uint32(binary.BigEndian.Uint16(b[i:]))
	}
	if len(b)%2 == 1 {
		sum += uint32(b[len(b)-1]) << 8
	}
	for sum > 0xffff {
		sum = sum>>16 + sum&0xffff
	}
	return ^uint16(sum)
}

// watch waits for a TCP segment to port p carrying mark, as it arrives on any card here.
func watch(p int, mark string, within time.Duration) error {
	fd, err := syscall.Socket(syscall.AF_PACKET, syscall.SOCK_DGRAM, int(htons(syscall.ETH_P_IP)))
	if err != nil {
		return err
	}
	defer syscall.Close(fd)
	deadline := time.Now().Add(within)
	buffer := make([]byte, 65536)
	for time.Now().Before(deadline) {
		left := syscall.NsecToTimeval(time.Until(deadline).Nanoseconds() + 1)
		if err := syscall.SetsockoptTimeval(fd, syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &left); err != nil {
			return err
		}
		n, _, err := syscall.Recvfrom(fd, buffer, 0)
		if err != nil {
			continue
		}
		if from, ok := carries(buffer[:n], p, []byte(mark)); ok {
			fmt.Printf("seen from=%s\n", from)
			return nil
		}
	}
	return fmt.Errorf("no segment to port %d carrying %s within %s", p, mark, within)
}

// carries tells whether the IPv4 packet b is a TCP segment to port p whose payload holds mark, and from where.
func carries(b []byte, p int, mark []byte) (string, bool) {
	if len(b) < 20 || b[0]>>4 != 4 || b[9] != syscall.IPPROTO_TCP {
		return "", false
	}
	ihl := int(b[0]&0x0f) * 4
	total := int(binary.BigEndian.Uint16(b[2:]))
	if total > len(b) || ihl+20 > total {
		return "", false
	}
	tcp := b[ihl:total]
	offset := int(tcp[12]>>4) * 4
	if offset < 20 || offset > len(tcp) || int(binary.BigEndian.Uint16(tcp[2:])) != p {
		return "", false
	}
	if !bytes.Contains(tcp[offset:], mark) {
		return "", false
	}
	return fmt.Sprintf("%s:%d", net.IP(b[12:16]), binary.BigEndian.Uint16(tcp[0:])), true
}

func htons(v uint16) uint16 { return v<<8 | v>>8 }

// bulk sends n bytes up and takes n bytes down through one connection to to, each compared by its sha256.
func bulk(to string, n int) error {
	conn, reader, _, _, err := call(0, to)
	if err != nil {
		return err
	}
	defer conn.Close()
	began := time.Now()
	_ = conn.SetDeadline(time.Now().Add(60 * time.Second))
	up := sha256.New()
	if _, err := fmt.Fprintf(conn, "take %d\n", n); err != nil {
		return err
	}
	if _, err := io.CopyN(io.MultiWriter(conn, up), stream(n), int64(n)); err != nil {
		return fmt.Errorf("sending %d bytes: %w", n, err)
	}
	line, err := reader.ReadString('\n')
	if err != nil {
		return fmt.Errorf("no sum for the %d bytes sent: %w", n, err)
	}
	if strings.TrimSpace(line) != hex.EncodeToString(up.Sum(nil)) {
		return fmt.Errorf("the %d bytes sent arrived with another sum", n)
	}
	if _, err := fmt.Fprintf(conn, "give %d\n", n); err != nil {
		return err
	}
	down, want := sha256.New(), sha256.New()
	if _, err := io.CopyN(down, reader, int64(n)); err != nil {
		return fmt.Errorf("taking %d bytes: %w", n, err)
	}
	if _, err := io.CopyN(want, stream(n), int64(n)); err != nil {
		return err
	}
	if !bytes.Equal(down.Sum(nil), want.Sum(nil)) {
		return fmt.Errorf("the %d bytes taken came with another sum", n)
	}
	fmt.Printf("same seconds=%.3f\n", time.Since(began).Seconds())
	return nil
}
