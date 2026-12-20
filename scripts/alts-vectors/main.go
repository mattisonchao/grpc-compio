// Command alts-vectors writes test vectors for grpc-compio-alts's ALTS record
// protocol, computed with Go's standard library (crypto/aes, crypto/cipher,
// crypto/hmac) so the Rust implementation, built on ring, is checked against
// an independent one.
//
// From the repository root:
//
//	(cd scripts/alts-vectors && go run .) > crates/grpc-compio-alts/tests/data/record_vectors.txt
//
// Each case is a block of "name = value" lines ended by a blank line. Byte
// strings are hex. A case seals `plaintext` as `sender` would, starting from
// the sender's frame counter `first_counter`, splitting it into frames whose
// length field is at most `max_frame_size`; `frames` is every frame, as sent.
package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
)

const (
	plainProtocol = "ALTSRP_GCM_AES128"
	rekeyProtocol = "ALTSRP_GCM_AES128_REKEY"
	messageType   = 6
	tagLen        = 16
	nonceLen      = 12
)

// sender holds one direction's state: the key material and the counter the
// next frame is sealed with.
type sender struct {
	rekey   bool
	key     []byte // AES key (plain) or the 32-byte key-derivation key (rekey)
	mask    [nonceLen]byte
	counter [nonceLen]byte
	// How many low counter bytes count frames before it runs out.
	countBytes int
}

func newSender(protocol string, keyData []byte, fromServer bool, first uint64) *sender {
	s := &sender{}
	switch protocol {
	case plainProtocol:
		s.key = keyData[:16]
		s.countBytes = 5
	case rekeyProtocol:
		s.rekey = true
		s.key = keyData[:32]
		copy(s.mask[:], keyData[32:44])
		s.countBytes = 8
	default:
		panic("unknown protocol " + protocol)
	}
	var low [8]byte
	binary.LittleEndian.PutUint64(low[:], first)
	copy(s.counter[:s.countBytes], low[:s.countBytes])
	if s.countBytes < 8 && first>>(8*s.countBytes) != 0 {
		panic("first counter does not fit")
	}
	if fromServer {
		s.counter[nonceLen-1] = 0x80
	}
	return s
}

func (s *sender) aead() cipher.AEAD {
	key := s.key
	if s.rekey {
		mac := hmac.New(sha256.New, s.key)
		mac.Write(s.counter[2:8])
		mac.Write([]byte{0x01})
		key = mac.Sum(nil)[:16]
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		panic(err)
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		panic(err)
	}
	return gcm
}

func (s *sender) nonce() []byte {
	n := s.counter
	if s.rekey {
		for i := range n {
			n[i] ^= s.mask[i]
		}
	}
	return n[:]
}

func (s *sender) next() {
	for i := 0; i < s.countBytes; i++ {
		s.counter[i]++
		if s.counter[i] != 0 {
			return
		}
	}
	panic("counter ran out")
}

func (s *sender) frame(plaintext []byte) []byte {
	sealed := s.aead().Seal(nil, s.nonce(), plaintext, nil)
	s.next()
	out := make([]byte, 8, 8+len(sealed))
	binary.LittleEndian.PutUint32(out[0:4], uint32(4+len(sealed)))
	binary.LittleEndian.PutUint32(out[4:8], messageType)
	return append(out, sealed...)
}

func (s *sender) seal(plaintext []byte, maxFrameSize int) []byte {
	chunk := maxFrameSize - 4 - tagLen
	if len(plaintext) == 0 {
		return s.frame(nil)
	}
	var out []byte
	for len(plaintext) > 0 {
		n := min(chunk, len(plaintext))
		out = append(out, s.frame(plaintext[:n])...)
		plaintext = plaintext[n:]
	}
	return out
}

// pattern is n deterministic bytes that differ per seed.
func pattern(seed byte, n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i*31) ^ seed
	}
	return b
}

// keyData is n bytes of key material named after label.
func keyData(label string, n int) []byte {
	var out []byte
	for i := byte(0); len(out) < n; i++ {
		h := sha256.Sum256(append([]byte(label), i))
		out = append(out, h[:]...)
	}
	return out[:n]
}

type testCase struct {
	name       string
	protocol   string
	fromServer bool
	first      uint64
	maxFrame   int
	plaintext  []byte
}

func main() {
	plainKey := keyData("alts-vectors plain", 16)
	rekeyKey := keyData("alts-vectors rekey", 44)
	cases := []testCase{
		{"plain-client-first", plainProtocol, false, 0, 16384, []byte("hello, alts")},
		{"plain-server-first", plainProtocol, true, 0, 16384, []byte("hello, alts")},
		{"plain-client-empty", plainProtocol, false, 0, 16384, nil},
		{"plain-client-later", plainProtocol, false, 0x0102030405, 16384, pattern(1, 100)},
		{"plain-server-last-usable", plainProtocol, true, 1<<40 - 2, 16384, pattern(2, 33)},
		{"plain-client-split", plainProtocol, false, 7, 1024, pattern(3, 3000)},
		{"plain-server-exact-frame", plainProtocol, true, 0, 1024, pattern(4, 1004)},
		{"rekey-client-first", rekeyProtocol, false, 0, 16384, []byte("hello, alts")},
		{"rekey-server-first", rekeyProtocol, true, 0, 16384, []byte("hello, alts")},
		{"rekey-client-empty", rekeyProtocol, false, 0, 16384, nil},
		{"rekey-client-boundary", rekeyProtocol, false, 65534, 1024, pattern(5, 2500)},
		{"rekey-server-boundary", rekeyProtocol, true, 65535, 16384, pattern(6, 40)},
		{"rekey-client-high", rekeyProtocol, false, 0x0001_0203_0405_fffe, 1024, pattern(7, 2000)},
		{"rekey-server-large", rekeyProtocol, true, 3, 16384, pattern(8, 18000)},
	}
	w := os.Stdout
	fmt.Fprintln(w, "# ALTS record protocol vectors, generated by scripts/alts-vectors with Go's")
	fmt.Fprintln(w, "# standard library. Do not edit; rerun the generator.")
	fmt.Fprintln(w)
	for _, c := range cases {
		key := plainKey
		if c.protocol == rekeyProtocol {
			key = rekeyKey
		}
		s := newSender(c.protocol, key, c.fromServer, c.first)
		frames := s.seal(c.plaintext, c.maxFrame)
		senderName := "client"
		if c.fromServer {
			senderName = "server"
		}
		fmt.Fprintf(w, "name = %s\n", c.name)
		fmt.Fprintf(w, "protocol = %s\n", c.protocol)
		fmt.Fprintf(w, "sender = %s\n", senderName)
		fmt.Fprintf(w, "key = %s\n", hex.EncodeToString(key))
		fmt.Fprintf(w, "max_frame_size = %d\n", c.maxFrame)
		fmt.Fprintf(w, "first_counter = %d\n", c.first)
		fmt.Fprintf(w, "plaintext = %s\n", hex.EncodeToString(c.plaintext))
		fmt.Fprintf(w, "frames = %s\n", hex.EncodeToString(frames))
		fmt.Fprintln(w)
	}
}
