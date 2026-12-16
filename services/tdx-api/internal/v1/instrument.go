// V1 品种解析层：把 instrumentId 与 providerRef 统一解析为唯一路由。
// 路由只允许指向一个事实源，任何字段冲突都直接拒绝，不做兜底下猜。
package v1

import (
	"fmt"
	"net/http"
	"strings"

	"KlineChartQuantGo/services/tdx-api/internal/directory"
	"KlineChartQuantGo/services/tdx-api/internal/instrument"
	"KlineChartQuantGo/services/tdx-api/internal/protocol"
)

// resolvedInstrument 解析后的品种信息，ID 与 Exchange 均由路由规范生成。
type resolvedInstrument struct {
	ID       string
	Symbol   string
	Exchange string
	Routing  instrument.Routing
}

// resolveInstrument 解析协议品种引用。
// 引用要求同时携带 id 与 providerRef；两者如果都能解析出路由必须完全一致。
func resolveInstrument(ref protocol.InstrumentReference, cache *directory.Cache) (resolvedInstrument, *v1APIError, int) {
	rawID := strings.TrimSpace(ref.Id)
	if rawID == "" {
		return resolvedInstrument{}, invalidRequest(fmt.Errorf("instrument.id is required")), http.StatusBadRequest
	}
	idRouting, symbol, err := instrument.ParseID(rawID, v1SourceID)
	if err != nil {
		return resolvedInstrument{}, invalidRequest(err), http.StatusBadRequest
	}

	refRouting, ok, err := instrument.ParseRef(map[string]any(ref.ProviderRef))
	if err != nil {
		return resolvedInstrument{}, invalidRequest(err), http.StatusBadRequest
	}
	if !ok {
		return resolvedInstrument{}, invalidRequest(fmt.Errorf("providerRef is required")), http.StatusBadRequest
	}
	if refRouting != idRouting {
		return resolvedInstrument{}, invalidRequest(fmt.Errorf(
			"instrumentId %q and providerRef %v disagree", rawID, ref.ProviderRef)), http.StatusBadRequest
	}
	routing := idRouting
	if err := routing.Validate(symbol); err != nil {
		return resolvedInstrument{}, invalidRequest(err), http.StatusBadRequest
	}

	exchange := instrument.Exchange(routing.Market)
	if routing.Kind == instrument.Ex {
		exchange = ""
		if cache != nil {
			item, apiErr, status := lookupInstrument(cache, symbol)
			if apiErr != nil {
				return resolvedInstrument{}, apiErr, status
			}
			exchange = item.Exchange
			if item.Routing != routing {
				return resolvedInstrument{}, invalidRequest(fmt.Errorf(
					"instrumentId %q does not match directory routing %v", rawID, item.Routing)), http.StatusBadRequest
			}
		}
	}

	return resolvedInstrument{
		ID:       routing.ID(v1SourceID, symbol),
		Symbol:   symbol,
		Exchange: exchange,
		Routing:  routing,
	}, nil, 0
}

// lookupInstrument 在证券目录中按代码精确匹配；缺失或重复均显式拒绝。
func lookupInstrument(cache *directory.Cache, symbol string) (directory.Item, *v1APIError, int) {
	if cache == nil {
		return directory.Item{}, &v1APIError{
			Code:    v1CodeUpstreamUnavailable,
			Message: "symbol directory unavailable",
		}, http.StatusServiceUnavailable
	}
	items, err := cache.Search(symbol, maxSearchLimit)
	if err != nil {
		return directory.Item{}, &v1APIError{Code: v1CodeUpstreamUnavailable, Message: err.Error()},
			http.StatusServiceUnavailable
	}
	found := make([]directory.Item, 0, 1)
	for _, item := range items {
		if item.Symbol == symbol {
			found = append(found, item)
		}
	}
	switch len(found) {
	case 1:
		return found[0], nil, 0
	case 0:
		return directory.Item{}, &v1APIError{
			Code:    v1CodeInstrumentNotFound,
			Message: fmt.Sprintf("no instrument with symbol %q", symbol),
		}, http.StatusNotFound
	default:
		candidates := make([]string, 0, len(found))
		for _, item := range found {
			candidates = append(candidates, item.Routing.ID(v1SourceID, item.Symbol))
		}
		return directory.Item{}, &v1APIError{
			Code:    v1CodeInvalidRequest,
			Message: fmt.Sprintf("symbol %q is ambiguous; pass instrumentId or providerRef (candidates: %v)", symbol, candidates),
		}, http.StatusBadRequest
	}
}

// invalidRequest 构造 INVALID_REQUEST 错误。
func invalidRequest(err error) *v1APIError {
	return &v1APIError{Code: v1CodeInvalidRequest, Message: err.Error()}
}
