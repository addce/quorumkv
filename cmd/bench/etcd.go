package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// etcdSender returns a function that sends one request to etcd over gRPC, the protocol of its own
// client. gRPC is HTTP/2 with a small header in front of each message, and etcd needs only two simple
// messages here. So this needs no other package. Reads are linearizable, the default of etcd.
func etcdSender(urls []string, conns int) func(client int, write bool, key, value string) error {
	url := etcdLeader(urls)
	clients := make([]*http.Client, conns) // each has one connection, for many requests at the same time
	for i := range clients {
		protocols := new(http.Protocols)
		protocols.SetUnencryptedHTTP2(true)
		clients[i] = &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Protocols: protocols}}
	}
	return func(client int, write bool, key, value string) error {
		method, message := "Range", field(1, key)
		if write {
			method, message = "Put", append(field(1, key), field(2, value)...)
		}
		body := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(message))) // 0: not compressed
		req, err := http.NewRequest("POST", url+"/etcdserverpb.KV/"+method, bytes.NewReader(append(body, message...)))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/grpc")
		req.Header.Set("TE", "trailers")
		resp, err := clients[client%conns].Do(req)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		answer, err := io.ReadAll(resp.Body)
		if err != nil {
			return err
		}
		// After an error there can be no body, and then the status is in the header.
		status := resp.Trailer.Get("Grpc-Status") + resp.Header.Get("Grpc-Status")
		if status != "0" {
			return fmt.Errorf("etcd: status %q %s%s", status, resp.Trailer.Get("Grpc-Message"), resp.Header.Get("Grpc-Message"))
		}
		if !write && len(answer) < len(value) {
			return fmt.Errorf("etcd: %s was not found", key)
		}
		return nil
	}
}

// field is one text field of a protobuf message.
func field(number byte, text string) []byte {
	b := binary.AppendUvarint([]byte{number<<3 | 2}, uint64(len(text)))
	return append(b, text...)
}

// etcdLeader finds the leader, because every request that goes to another server takes a detour.
func etcdLeader(urls []string) string {
	for range 50 {
		for _, url := range urls {
			resp, err := http.Get(url + "/metrics")
			if err != nil {
				continue
			}
			metrics, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if strings.Contains(string(metrics), "\netcd_server_is_leader 1\n") {
				return url
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	log.Fatal("no etcd leader in 5 seconds. Is it running? Start it with: make etcd")
	return ""
}
