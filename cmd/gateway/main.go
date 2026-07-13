package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/proxy"
	fiberrecover "github.com/gofiber/fiber/v2/middleware/recover"

	"github.com/manuja1999/go-ratelimit/internal/gateway"
	"github.com/manuja1999/go-ratelimit/middleware"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "fatal:", err)
		os.Exit(1)
	}
}

func run() error {
	// Lightweight probe used by the Docker healthcheck (distroless has no shell).
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		return healthcheck()
	}

	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	cfg, err := gateway.Load()
	if err != nil {
		return err
	}

	limiter, keyFn, closer, err := gateway.Build(cfg)
	if err != nil {
		return fmt.Errorf("build limiter: %w", err)
	}
	defer func() { _ = closer.Close() }()

	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Use(fiberrecover.New())

	// Health check is registered before the limiter so it is never throttled.
	app.Get("/healthz", func(c *fiber.Ctx) error {
		return c.JSON(fiber.Map{"status": "ok"})
	})

	app.Use(middleware.Fiber(middleware.FiberConfig{
		Limiter:  limiter,
		KeyFunc:  keyFn,
		FailOpen: cfg.FailOpen,
	}))

	// Everything else is proxied to the upstream.
	app.All("/*", func(c *fiber.Ctx) error {
		target := cfg.UpstreamURL + c.OriginalURL()
		if err := proxy.Do(c, target); err != nil {
			return fiber.NewError(fiber.StatusBadGateway, "upstream error")
		}
		c.Response().Header.Del(fiber.HeaderServer)
		return nil
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	serverErr := make(chan error, 1)
	go func() {
		addr := fmt.Sprintf(":%d", cfg.Port)
		log.Info("gateway starting",
			"addr", addr, "upstream", cfg.UpstreamURL,
			"algorithm", cfg.Algorithm, "rate", cfg.Rate, "period", cfg.Period.String(),
			"backend", backendName(cfg))
		serverErr <- app.Listen(addr)
	}()

	select {
	case err := <-serverErr:
		return err
	case <-ctx.Done():
		log.Info("shutdown signal received; draining")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
		defer cancel()
		return app.ShutdownWithContext(shutdownCtx)
	}
}

func backendName(cfg gateway.Config) string {
	if cfg.RedisAddr != "" {
		return "redis"
	}
	return "memory"
}

func healthcheck() error {
	port := 8080
	if v := os.Getenv("PORT"); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			port = n
		}
	}
	client := &http.Client{Timeout: 3 * time.Second}
	resp, err := client.Get(fmt.Sprintf("http://localhost:%d/healthz", port))
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return nil
}
