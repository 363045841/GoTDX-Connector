// 本文件验证协议品种 ID 的解析规则：只接受稳定 ID，不合法或缺少市场信息时直接拒绝。
package v1

import (
	"net/http"
	"testing"
)

// TestResolveInstrumentRules 验证 instrumentId 解析出的路由必须完整合法。
func TestResolveInstrumentRules(t *testing.T) {
	cases := []struct {
		name    string
		id      string
		wantID  string
		wantErr bool
	}{
		{name: "stock id", id: "gotdx:stock:1:600519", wantID: "gotdx:stock:1:600519"},
		{name: "index id", id: "gotdx:index:1:000001", wantID: "gotdx:index:1:000001"},
		{name: "empty id", id: "", wantErr: true},
		{name: "missing source", id: "stock:1:600519", wantErr: true},
		{name: "unknown kind", id: "gotdx:bond:1:600519", wantErr: true},
		{name: "ex instrument", id: "gotdx:ex:31:HSI", wantID: "gotdx:ex:31:HSI"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolved, apiErr, status := resolveInstrument(tc.id, nil)
			if tc.wantErr {
				if apiErr == nil || status != http.StatusBadRequest || apiErr.Code != v1CodeInvalidRequest {
					t.Fatalf("resolve = %#v %#v status=%d, want 400 INVALID_REQUEST", resolved, apiErr, status)
				}
				return
			}
			if apiErr != nil || resolved.ID != tc.wantID {
				t.Fatalf("resolve = %#v %#v, want id %q", resolved, apiErr, tc.wantID)
			}
		})
	}
}
