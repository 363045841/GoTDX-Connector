// 验证 HTTP 路由层的 panic 恢复响应符合协议错误信封。
package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

// TestPanicRecoveryReturnsProtocolErrorEnvelope 确认 v2 路由 panic 时返回协议错误信封。
func TestPanicRecoveryReturnsProtocolErrorEnvelope(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.Use(recoveryMiddleware())
	router.GET("/api/v2/market-data/panic", func(*gin.Context) {
		panic("boom")
	})

	response := httptest.NewRecorder()
	router.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/api/v2/market-data/panic", nil))
	if response.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d, want 500", response.Code)
	}
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
		RequestID string `json:"requestId"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if body.Error.Code != "INTERNAL" || body.Error.Message != "internal server error" {
		t.Fatalf("error = %+v, want INTERNAL/internal server error", body.Error)
	}
	if body.RequestID == "" {
		t.Fatal("requestId is empty")
	}
}
