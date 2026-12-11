// ci-ssh-proxy tunnels OpenSSH through the runner's HTTP(S) proxy.
package main

import (
	"bufio"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"time"
)

func tunnel() error {
	if len(os.Args) != 3 {
		return fmt.Errorf("usage: ci-ssh-proxy host port")
	}
	proxy := ""
	for _, key := range []string{"https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY"} {
		if proxy = os.Getenv(key); proxy != "" {
			break
		}
	}
	endpoint, err := url.Parse(proxy)
	if err != nil || endpoint.Hostname() == "" {
		return fmt.Errorf("a valid HTTP(S) proxy is required")
	}
	address := endpoint.Host
	if endpoint.Port() == "" {
		port := "80"
		if endpoint.Scheme == "https" {
			port = "443"
		}
		address = net.JoinHostPort(endpoint.Hostname(), port)
	}
	dialer := &net.Dialer{Timeout: 20 * time.Second, KeepAlive: 30 * time.Second}
	var connection net.Conn
	switch endpoint.Scheme {
	case "http":
		connection, err = dialer.Dial("tcp", address)
	case "https":
		connection, err = tls.DialWithDialer(dialer, "tcp", address, &tls.Config{ServerName: endpoint.Hostname(), MinVersion: tls.VersionTLS12})
	default:
		return fmt.Errorf("proxy must use HTTP or HTTPS")
	}
	if err != nil {
		return fmt.Errorf("connect to proxy: %w", err)
	}
	defer connection.Close()
	if err := connection.SetDeadline(time.Now().Add(30 * time.Second)); err != nil {
		return err
	}
	target := net.JoinHostPort(os.Args[1], os.Args[2])
	request := &http.Request{Method: http.MethodConnect, URL: &url.URL{Opaque: target}, Host: target, Header: make(http.Header)}
	if endpoint.User != nil {
		password, _ := endpoint.User.Password()
		request.Header.Set("Proxy-Authorization", "Basic "+base64.StdEncoding.EncodeToString([]byte(endpoint.User.Username()+":"+password)))
	}
	if err := request.Write(connection); err != nil {
		return fmt.Errorf("send CONNECT: %w", err)
	}
	reader := bufio.NewReader(connection)
	response, err := http.ReadResponse(reader, request)
	if err != nil {
		return fmt.Errorf("read CONNECT response: %w", err)
	}
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("proxy CONNECT failed: %s", response.Status)
	}
	if err := connection.SetDeadline(time.Time{}); err != nil {
		return err
	}
	// Keep bytes already buffered after the HTTP headers (e.g. an SSH banner).
	go func() {
		_, _ = io.Copy(connection, os.Stdin)
		if writer, ok := connection.(interface{ CloseWrite() error }); ok {
			_ = writer.CloseWrite()
		}
	}()
	_, err = io.Copy(os.Stdout, reader)
	return err
}

func main() {
	if err := tunnel(); err != nil {
		fmt.Fprintln(os.Stderr, "ci-ssh-proxy:", err)
		os.Exit(1)
	}
}
