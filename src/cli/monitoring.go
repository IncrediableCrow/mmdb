package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"

	"mmdb/src/integration"
)

func monitoring(command string, args []string, out io.Writer) error {
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	config := flags.String("config", "/etc/mmdb/mmdb.conf", "путь к конфигурации сервиса")
	jsonFormat := flags.Bool("json", false, "локальный JSON snapshot")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("неожиданный позиционный аргумент")
	}
	d, err := integration.ReadInitializationDefaults(*config)
	if err != nil {
		return err
	}
	if !d.Metrics.Enabled {
		return errors.New("экспортёр выключен")
	}
	host, port, err := net.SplitHostPort(d.Metrics.Address())
	if err != nil {
		return err
	}
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() {
		host = "::1"
		if ip.To4() != nil {
			host = "127.0.0.1"
		}
	}
	path := "/metrics"
	if command == "diagnostics" || *jsonFormat {
		path = "/diagnostics"
	}
	transport := &http.Transport{}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+net.JoinHostPort(host, port)+path, nil)
	if err != nil {
		return err
	}
	response, err := client.Do(req)
	if err != nil {
		return err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("экспортёр вернул HTTP %d", response.StatusCode)
	}
	const maxReport = 1 << 20
	n, err := io.Copy(out, io.LimitReader(response.Body, maxReport+1))
	if err == nil && n > maxReport {
		return errors.New("превышен размер отчёта")
	}
	return err
}
