// Command connect-proxy is a minimal HTTP CONNECT proxy for the proxy
// interop case (scripts/interop/proxy.sh). It tunnels each CONNECT to its
// target and logs one "CONNECT host:port" line per tunnel, so the case can
// tell that a client's calls went through it. Standard library only.
package main

import (
	"bufio"
	"flag"
	"io"
	"log"
	"net"
	"net/http"
	"os"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:3128", "the address to listen on")
	flag.Parse()
	log.SetFlags(0)
	log.SetOutput(os.Stdout)
	l, err := net.Listen("tcp", *listen)
	if err != nil {
		log.Fatal(err)
	}
	for {
		c, err := l.Accept()
		if err != nil {
			log.Fatal(err)
		}
		go tunnel(c)
	}
}

func tunnel(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	req, err := http.ReadRequest(r)
	if err != nil {
		return
	}
	if req.Method != http.MethodConnect {
		io.WriteString(c, "HTTP/1.1 405 Method Not Allowed\r\n\r\n")
		return
	}
	up, err := net.Dial("tcp", req.Host)
	if err != nil {
		io.WriteString(c, "HTTP/1.1 502 Bad Gateway\r\n\r\n")
		return
	}
	defer up.Close()
	log.Printf("CONNECT %s", req.Host)
	io.WriteString(c, "HTTP/1.1 200 Connection Established\r\n\r\n")
	done := make(chan struct{}, 2)
	// r may already hold bytes the client sent after the request.
	go func() { io.Copy(up, r); done <- struct{}{} }()
	go func() { io.Copy(c, up); done <- struct{}{} }()
	<-done
}
