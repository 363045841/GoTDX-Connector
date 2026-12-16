// 本文件验证协议生成的 InstrumentReference（id + providerRef）解析规则与冲突拒绝。
package v1

import (
	"net/http"
	"testing"

	"KlineChartQuantGo/services/tdx-api/internal/protocol"
)

// TestResolveInstrumentRules 验证 id 与 providerRef 必须合法且路由一致。
func TestResolveInstrumentRules(t *testing.T) {
	cases := []struct {
		name    string
		ref     protocol.InstrumentReference
		wantID  string
		wantErr bool
	}{
		{
			name: "stock id 与 providerRef 一致",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:stock:1:600519",
				ProviderRef: protocol.ProviderRef{"kind": "stock", "market": float64(1)},
			},
			wantID: "gotdx:stock:1:600519",
		},
		{
			name: "index 未冲突",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:index:1:000001",
				ProviderRef: protocol.ProviderRef{"kind": "index", "market": float64(1)},
			},
			wantID: "gotdx:index:1:000001",
		},
		{
			name: "id 与 providerRef 冲突",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:index:0:000001",
				ProviderRef: protocol.ProviderRef{"kind": "index", "market": float64(1)},
			},
			wantErr: true,
		},
		{
			name: "缺少 id",
			ref: protocol.InstrumentReference{
				ProviderRef: protocol.ProviderRef{"kind": "stock", "market": float64(1)},
			},
			wantErr: true,
		},
		{
			name: "缺少 providerRef",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:stock:1:600519",
				ProviderRef: protocol.ProviderRef{},
			},
			wantErr: true,
		},
		{
			name: "index 主市场不匹配",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:index:0:000001",
				ProviderRef: protocol.ProviderRef{"kind": "index", "market": float64(0)},
			},
			wantErr: true,
		},
		{
			name: "providerRef 缺少 market",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:stock:1:600519",
				ProviderRef: protocol.ProviderRef{"kind": "stock"},
			},
			wantErr: true,
		},
		{
			name: "扩展行情",
			ref: protocol.InstrumentReference{
				Id:          "gotdx:ex:31:HSI",
				ProviderRef: protocol.ProviderRef{"kind": "ex", "category": float64(31)},
			},
			wantID: "gotdx:ex:31:HSI",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resolved, apiErr, status := resolveInstrument(tc.ref, nil)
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
