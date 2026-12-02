package gateway

import (
	"bytes"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/svcforge/service-forge/core/config"
)

func TestHTTPRouteForwardsMultipartBodies(t *testing.T) {
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, _ := mw.CreateFormFile("file", "a.txt")
	_, _ = part.Write([]byte("file contents"))
	_ = mw.WriteField("name", "value")
	_ = mw.Close()

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !bytes.Equal(body, form.Bytes()) {
			t.Errorf("upstream got %d body bytes, want the %d sent", len(body), form.Len())
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer upstream.Close()
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/upload", Target: upstream.URL})
	req := httptest.NewRequest(http.MethodPost, "/upload", bytes.NewReader(form.Bytes()))
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := gw.app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestMultipartFormStillParsesOnDemand(t *testing.T) {
	gw := newTestHTTPGateway(t, config.GatewayRouteConfig{Method: "*", Path: "/unused", Target: "http://127.0.0.1:1"})
	gw.app.Post("/form", func(c *fiber.Ctx) error {
		file, err := c.FormFile("file")
		if err != nil {
			return err
		}
		return c.SendString(file.Filename + " " + c.FormValue("name"))
	})
	var form bytes.Buffer
	mw := multipart.NewWriter(&form)
	part, _ := mw.CreateFormFile("file", "a.txt")
	_, _ = part.Write([]byte("x"))
	_ = mw.WriteField("name", "value")
	_ = mw.Close()
	req := httptest.NewRequest(http.MethodPost, "/form", &form)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	resp, err := gw.app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "a.txt value" {
		t.Fatalf("form handler = %d %q", resp.StatusCode, body)
	}
}
