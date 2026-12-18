// 本包验证 V1 交易日历接口：从连接器自有 gotdx 交易日历数据库读取已确定的期货日线槽位。
package v1

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"KlineChartQuantGo/services/tdx-api/internal/client"
	"KlineChartQuantGo/services/tdx-api/internal/protocol"
)

// TestTradingCalendarHoliday 验证节假日数据库处理和节非交易日的跳过。
func TestTradingCalendarHoliday(t *testing.T) {
	zone, err := time.LoadLocation("Asia/Shanghai")
	if err != nil {
		t.Fatal(err)
	}
	anchor := time.Date(2026, 2, 13, 15, 0, 0, 0, zone).UnixMilli()
	router := newV1TestRouter(nil, func() client.Status { return client.Status{Ready: true} })
	body, err := json.Marshal(protocol.TradingCalendarRequest{
		SourceId: "gotdx",
		Instrument: protocol.InstrumentReference{
			Id:          "gotdx:ex:47:rb2610",
			ProviderRef: protocol.ProviderRef{"kind": "ex", "category": float64(47)},
		},
		Period:          protocol.KLinePeriod(periodDaily),
		Adjustment:      protocol.KLineAdjustmentNone,
		Aggregation:     protocol.BarAggregationOriginal,
		AnchorTimestamp: int(anchor),
		Count:           2,
	})
	if err != nil {
		t.Fatal(err)
	}
	resp := v1Request(router, http.MethodPost, "/api/v2/market-data/trading-calendar", string(body))
	if resp.Code != http.StatusOK {
		t.Fatalf("response %d: %s", resp.Code, resp.Body.String())
	}
	var result struct {
		Data protocol.TradingCalendarData `json:"data"`
	}
	if err := json.Unmarshal(resp.Body.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if len(result.Data.FutureTimestamps) != 2 || result.Data.FutureTimestamps[0] != int(time.Date(2026, 2, 24, 15, 0, 0, 0, zone).UnixMilli()) {
		t.Fatalf("unexpected calendar: %+v", result.Data)
	}
}

// TestTradingCalendarRejectsUnsupportedSeries 验证没有真实日历的交易所不提供预测标签。
func TestTradingCalendarRejectsUnsupportedSeries(t *testing.T) {
	router := newV1TestRouter(nil, func() client.Status { return client.Status{Ready: true} })
	resp := v1Request(router, http.MethodPost, "/api/v2/market-data/trading-calendar", `{"sourceId":"gotdx","instrument":{"id":"gotdx:stock:1:600519","providerRef":{"kind":"stock","market":1}},"period":"D","adjustment":"none","aggregation":"original","anchorTimestamp":1760000000000,"count":3}`)
	if resp.Code != http.StatusUnprocessableEntity {
		t.Fatalf("unexpected response %d: %s", resp.Code, resp.Body.String())
	}
}

// TestTradingCalendarCapabilities 验证品种能力只扩展数据库覆盖的期货合约。
func TestTradingCalendarCapabilities(t *testing.T) {
	if _, ok := futuresCalendarExchange("FUTURES", "rb2610"); !ok {
		t.Fatal("SHFE futures must be supported")
	}
	if _, ok := futuresCalendarExchange("SH", "600519"); ok {
		t.Fatal("stocks must not be advertised")
	}
	if _, ok := futuresCalendarExchange("FUTURES", "UNKNOWN2610"); ok {
		t.Fatal("unknown futures must not be advertised")
	}
}

// TestFuturesCalendarVenues 验证前缀与注册一致：格式合法且无空前缀或重复前缀。
func TestFuturesCalendarVenues(t *testing.T) {
	wantVenues := map[string]bool{"SHFE": true, "INE": true, "DCE": true, "CZCE": true, "CFFEX": true}
	seen := map[string]int{}
	for _, entry := range futuresCalendarVenues {
		if !wantVenues[entry.venue] {
			t.Fatalf("unexpected venue %q; 数据库 exchange 仅接受 %v", entry.venue, wantVenues)
		}
		if !strings.HasPrefix(entry.codes, " ") || !strings.HasSuffix(entry.codes, " ") {
			t.Fatalf("%s codes must be space padded: %q", entry.venue, entry.codes)
		}
		if strings.Contains(entry.codes, "  ") {
			t.Fatalf("%s codes must not contain empty prefix: %q", entry.venue, entry.codes)
		}
		for _, prefix := range strings.Fields(entry.codes) {
			seen[prefix]++
			venue, ok := futuresCalendarExchange("FUTURES", prefix+"2610")
			if !ok || venue != entry.venue {
				t.Fatalf("prefix %q resolved to %q/%v, want %q", prefix, venue, ok, entry.venue)
			}
		}
	}
	if len(seen) == 0 {
		t.Fatal("venue table is empty")
	}
}

// TestFuturesCalendarPrefixIsolation 验证短前缀不会误吞更长商品代码。
func TestFuturesCalendarPrefixIsolation(t *testing.T) {
	cases := map[string]string{
		"I2610":  "DCE",
		"IC2610": "CFFEX",
		"L2610":  "DCE",
		"LU2610": "INE",
		"P2610":  "DCE",
		"TA2610": "CZCE",
		"T2610":  "CFFEX",
		"2601":   "",
	}
	for symbol, want := range cases {
		venue, _ := futuresCalendarExchange("FUTURES", symbol)
		if venue != want {
			t.Fatalf("%s resolved to %q, want %q", symbol, venue, want)
		}
	}
}
