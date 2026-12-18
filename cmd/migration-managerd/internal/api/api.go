// Package api provides REST API endpoints for Migration Manager.
//
// swagger:meta
// title: Migration Manager API
// version: 1.0
// host: localhost:6443
// basePath: /
// schemes:
// - https
// consumes:
// - application/json
// produces:
// - application/json
// Description: Migration Manager REST API
package api

import (
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"path/filepath"
	"strings"
	"time"

	incusAPI "github.com/lxc/incus/v7/shared/api"

	"github.com/FuturFusion/migration-manager/internal/logsanitize"
	"github.com/FuturFusion/migration-manager/internal/server/request"
	"github.com/FuturFusion/migration-manager/internal/server/response"
)

// APIEndpoint represents a URL in our API.
type APIEndpoint struct {
	Path   string // Path pattern for this endpoint.
	Get    APIEndpointAction
	Head   APIEndpointAction
	Put    APIEndpointAction
	Post   APIEndpointAction
	Delete APIEndpointAction
	Patch  APIEndpointAction
}

func (a *APIEndpoint) Action(method string) (*APIEndpointAction, error) {
	switch method {
	case "GET":
		return &a.Get, nil
	case "HEAD":
		return &a.Head, nil
	case "PUT":
		return &a.Put, nil
	case "POST":
		return &a.Post, nil
	case "DELETE":
		return &a.Delete, nil
	case "PATCH":
		return &a.Patch, nil
	default:
		return nil, fmt.Errorf("Unknown request method %q", method)
	}
}

// APIEndpointAction represents an action on an API endpoint.
type APIEndpointAction struct {
	Handler        func(d *Daemon, r *http.Request) response.Response
	AccessHandler  func(d *Daemon, r *http.Request) response.Response
	Authenticator  Authenticator
	AllowUntrusted bool
}

// swagger:operation GET / server api_get
//
//	Get the supported API endpoints
//
//	Returns a list of supported API versions (URLs).
//
//	---
//	produces:
//	  - application/json
//	responses:
//	  "200":
//	    description: API endpoints
//	    schema:
//	      type: object
//	      description: Sync response
//	      properties:
//	        type:
//	          type: string
//	          description: Response type
//	          example: sync
//	        status:
//	          type: string
//	          description: Status description
//	          example: Success
//	        status_code:
//	          type: integer
//	          description: Status code
//	          example: 200
//	        metadata:
//	          type: array
//	          description: List of endpoints
//	          items:
//	            type: string
//	          example: ["/1.0"]
func restServer(d *Daemon) *http.Server {
	router := http.NewServeMux()

	uiDir := uiHTTPDir{http.Dir(filepath.Join(d.os.ShareDir, "ui"))}
	fileServer := http.FileServer(uiDir)

	router.Handle("/ui/", http.StripPrefix("/ui/", fileServer))
	router.HandleFunc("/ui", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ui/", http.StatusMovedPermanently)
	})

	// OIDC browser login
	router.HandleFunc("/oidc/login", func(w http.ResponseWriter, r *http.Request) {
		verifier := d.OIDCVerifier()
		if verifier == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		verifier.Login(w, r)
	})

	router.HandleFunc("/oidc/callback", func(w http.ResponseWriter, r *http.Request) {
		verifier := d.OIDCVerifier()
		if verifier == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		verifier.Callback(w, r)
	})

	router.HandleFunc("/oidc/logout", func(w http.ResponseWriter, r *http.Request) {
		verifier := d.OIDCVerifier()
		if verifier == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}

		verifier.Logout(w, r)
	})

	router.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		if r.URL.Path != "/" {
			slog.Info("Sending top level 404", slog.String("url", logsanitize.URL(r.URL)), slog.String("method", r.Method), slog.String("remote", r.RemoteAddr))
			_ = response.NotFound(nil).Render(w)
			return
		}

		ua := r.Header.Get("User-Agent")
		if strings.Contains(ua, "Gecko") {
			// Web browser handling.
			http.Redirect(w, r, "/ui/", http.StatusMovedPermanently)
		}

		_ = response.SyncResponse(true, []string{"/1.0"}).Render(w)
	})

	for _, c := range api10 {
		d.createCmd(router, "1.0", c)
	}

	for _, c := range apiInternal {
		d.createCmd(router, "internal", c)
	}

	d.createCmd(router, "os/", incusOSProxyCmd)
	d.createCmd(router, "", acmeChallengeCmd)

	return &http.Server{
		Handler:           workerBodyDeadline(router, workerBodyReadTimeout),
		ConnContext:       request.SaveConnectionInContext,
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       30 * time.Second,
		TLSConfig: &tls.Config{
			NextProtos: []string{"h2", "http/1.1"},
			ClientAuth: tls.RequestClientCert,
		},
	}
}

var workerBodyReadTimeout = 30 * time.Second

// Install the deadline before authentication, which can read the logs form.
func workerBodyDeadline(router *http.ServeMux, timeout time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.Body != http.NoBody {
			_, pattern := router.Handler(r)
			switch pattern {
			case "/internal/" + workerUpdateCmd.Path, "/internal/" + workerLoginCmd.Path, "/internal/" + workerLogsCmd.Path:
				controller := http.NewResponseController(w)
				err := controller.SetReadDeadline(time.Now().Add(timeout))
				if err != nil {
					_ = response.SmartError(incusAPI.StatusErrorf(http.StatusServiceUnavailable, "Worker request read deadline unavailable")).Render(w)
					return
				}

				// Keep the original body visible to net/http's connection reuse checks.
				r = r.WithContext(r.Context())
				r.Body = &workerDeadlineBody{ReadCloser: r.Body, controller: controller}
			}
		}

		router.ServeHTTP(w, r)
	})
}

type workerDeadlineBody struct {
	io.ReadCloser
	controller *http.ResponseController
}

// Leave incomplete bodies under the deadline while HTTP/1 drains them.
func (b *workerDeadlineBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF && b.controller != nil {
		clearErr := b.controller.SetReadDeadline(time.Time{})
		b.controller = nil
		if clearErr != nil {
			slog.Warn("Failed to clear worker request read deadline")
		}
	}

	return n, err
}

type uiHTTPDir struct {
	http.FileSystem
}

// Open is part of the http.FileSystem interface.
func (httpFS uiHTTPDir) Open(name string) (http.File, error) {
	fsFile, err := httpFS.FileSystem.Open(name)
	if err != nil && errors.Is(err, fs.ErrNotExist) {
		return httpFS.FileSystem.Open("index.html")
	}

	return fsFile, err
}
