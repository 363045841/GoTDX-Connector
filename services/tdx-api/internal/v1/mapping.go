// V1 协议映射层：周期/复权/时区/品种类型转换，以及内部领域数据到协议生成 DTO 的映射。
// 所有 wire DTO 均来自 internal/protocol 的 Schema 生成代码，本文件不再手写协议字段。
package v1

import (
	"math"
	"strings"

	"KlineChartQuantGo/services/tdx-api/internal/directory"
	"KlineChartQuantGo/services/tdx-api/internal/domain"
	"KlineChartQuantGo/services/tdx-api/internal/protocol"
	"github.com/bensema/gotdx/proto"
)

// v1SourceID 当前唯一的数据源 ID。
const v1SourceID = "gotdx"

// v1KLinePeriods 支持暴露的标准 K 线周期，与前端的 KLinePeriod 枚举对齐。
// periodDaily 是日线规范周期标识，供翻译表、报价与交易日历共用同一字面量。
const periodDaily = "D"

// periodCategory 是 gotdx 周期翻译表的唯一条目：规范周期与 TDX K 线 category 一一对应。
type periodCategory struct {
	period   string
	category uint16
}

// v1PeriodMappings 是唯一周期事实来源，按规范周期由细到粗排列；能力声明和请求校验映射都从它派生。
var v1PeriodMappings = []periodCategory{
	{"1", 8}, {"5", 0}, {"15", 1}, {"30", 2}, {"60", 3},
	{periodDaily, 4}, {"W", 5}, {"M", 6}, {"3M", 10}, {"12M", 11},
}

// v1KLinePeriods 由同一张翻译表派生的能力声明顺序，禁止再单独维护周期字面量列表。
var v1KLinePeriods = func() []protocol.KLinePeriod {
	periods := make([]protocol.KLinePeriod, 0, len(v1PeriodMappings))
	for _, mapping := range v1PeriodMappings {
		periods = append(periods, protocol.KLinePeriod(mapping.period))
	}
	return periods
}()

// v1PeriodToCategory 是翻译表的请求路径索引，用于把规范周期映射为 gotdx K 线 category。
var v1PeriodToCategory = func() map[string]uint16 {
	periods := make(map[string]uint16, len(v1PeriodMappings))
	for _, mapping := range v1PeriodMappings {
		periods[mapping.period] = mapping.category
	}
	return periods
}()

// v1AdjustToUint 标准复权方式到 gotdx adjust 参数的映射。
var v1AdjustToUint = map[string]uint16{
	"none": 0, "qfq": 1, "hfq": 2, "splits": 0,
}

// v1SourceCapabilitiesFor 构建 gotdx 源级能力声明。
func v1SourceCapabilitiesFor() protocol.SourceCapabilities {
	return protocol.SourceCapabilities{
		InstrumentTypes: []protocol.InstrumentType{
			"stock", "index", "fund", "future", "option", "forex",
		},
		Bars: &protocol.BarCapability{
			Periods:           append([]protocol.KLinePeriod(nil), v1KLinePeriods...),
			Adjustments:       []protocol.KLineAdjustment{"qfq", "hfq", "none"},
			MaxBarsPerRequest: intPtr(v1MaxBarsPerRequest),
		},
		Aggregations:   []protocol.BarAggregation{protocol.BarAggregationOriginal},
		LiveBars:       true,
		TimeShare:      true,
		TimeShareRange: &protocol.TimeShareRangeCapability{MaxTradingDays: v1MaxTimeShareRangeDays},
	}
}

// v1MarketModels 返回 GoTDX 支持的 A 股/港股/美股市场模型。
func v1MarketModels() []protocol.MarketModel {
	weekdays := []int{1, 2, 3, 4, 5}
	return []protocol.MarketModel{
		{
			Id: "CN", TimeZone: "Asia/Shanghai",
			DayBoundary:           protocol.DayBoundary{Time: "00:00", Zone: "Asia/Shanghai"},
			Sessions:              []protocol.SessionRange{{Open: 570, Close: 690}, {Open: 780, Close: 900}},
			SlotMinutes:           1,
			DefaultAggregation:    protocol.BarAggregationOriginal,
			SupportedAggregations: []protocol.BarAggregation{protocol.BarAggregationOriginal},
			PageLimit:             v1MaxBarsPerRequest,
			TradingDays:           weekdays,
		},
		{
			Id: "HK", TimeZone: "Asia/Hong_Kong",
			DayBoundary:           protocol.DayBoundary{Time: "00:00", Zone: "Asia/Hong_Kong"},
			Sessions:              []protocol.SessionRange{{Open: 570, Close: 720}, {Open: 780, Close: 960}},
			SlotMinutes:           1,
			DefaultAggregation:    protocol.BarAggregationOriginal,
			SupportedAggregations: []protocol.BarAggregation{protocol.BarAggregationOriginal},
			PageLimit:             v1MaxBarsPerRequest,
			TradingDays:           weekdays,
		},
		{
			Id: "US", TimeZone: "America/New_York",
			DayBoundary:           protocol.DayBoundary{Time: "00:00", Zone: "America/New_York"},
			Sessions:              []protocol.SessionRange{{Open: 570, Close: 960}},
			SlotMinutes:           1,
			DefaultAggregation:    protocol.BarAggregationOriginal,
			SupportedAggregations: []protocol.BarAggregation{protocol.BarAggregationOriginal},
			PageLimit:             v1MaxBarsPerRequest,
			TradingDays:           weekdays,
		},
	}
}

// v1InstrumentCapabilitiesFor 返回指定 kind 品种实际支持的能力声明。
// kind=stock 支持复权；index/ex 不支持复权；实时 K 线仅 A 股/指数提供。
func v1InstrumentCapabilitiesFor(kind string) protocol.InstrumentCapabilities {
	adjustments := []protocol.KLineAdjustment{protocol.KLineAdjustmentNone}
	if kind == domain.KindStock {
		adjustments = []protocol.KLineAdjustment{
			protocol.KLineAdjustmentQfq,
			protocol.KLineAdjustmentHfq,
			protocol.KLineAdjustmentNone,
		}
	}
	return protocol.InstrumentCapabilities{
		Bars: protocol.BarCapability{
			Periods:           append([]protocol.KLinePeriod(nil), v1KLinePeriods...),
			Adjustments:       adjustments,
			MaxBarsPerRequest: intPtr(v1MaxBarsPerRequest),
		},
		TradingCalendar: false,
		TimeShare:       true,
		TimeShareRange:  &protocol.TimeShareRangeCapability{MaxTradingDays: v1MaxTimeShareRangeDays},
	}
}

// intPtr 返回 int 的地址。
func intPtr(value int) *int { return &value }

// v1AdjustmentSupported 判断复权方式是否在指定 kind 的支持范围内。
func v1AdjustmentSupported(kind, adjustment string) bool {
	target := protocol.KLineAdjustment(adjustment)
	for _, a := range v1InstrumentCapabilitiesFor(kind).Bars.Adjustments {
		if a == target {
			return true
		}
	}
	return false
}

// v1ExchangeToTimezone 由交易所代码推断品种会话时区。
func v1ExchangeToTimezone(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "HK":
		return "Asia/Hong_Kong"
	case "US":
		return "America/New_York"
	default:
		return "Asia/Shanghai"
	}
}

// v1ExchangeToMarketModel 由交易所代码映射到前端 MarketSessionRegistry 的市场模型标识。
func v1ExchangeToMarketModel(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "HK":
		return "HK"
	case "US":
		return "US"
	default:
		return "CN"
	}
}

// v1ExchangeToCurrency 由交易所代码推断计价货币。
func v1ExchangeToCurrency(exchange string) string {
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "HK":
		return "HKD"
	case "US":
		return "USD"
	default:
		return "CNY"
	}
}

// v1InstrumentType 将品种 kind 与交易所归一为前端品种类型。
func v1InstrumentType(exchange, kind string) protocol.InstrumentType {
	if kind == domain.KindIndex {
		return "index"
	}
	if kind == domain.KindStock {
		return "stock"
	}
	switch strings.ToUpper(strings.TrimSpace(exchange)) {
	case "CN", "HK", "US":
		return "stock"
	case "FUND", "MONEY", "MONEY_FUND":
		return "fund"
	case "FUTURES":
		return "future"
	case "FX":
		return "forex"
	case "OPTION":
		return "option"
	case "CRYPTO":
		return "crypto"
	default:
		return "unknown"
	}
}

// toV1Instrument 将目录条目映射为协议生成的品种描述。
func toV1Instrument(item directory.Item) protocol.InstrumentDescriptor {
	kind := string(item.Routing.Kind)
	instrumentType := v1InstrumentType(item.Exchange, kind)
	caps := v1InstrumentCapabilitiesFor(kind)
	if _, ok := futuresCalendarExchange(item.Exchange, item.Symbol); ok {
		caps.TradingCalendar = true
	}
	currency := v1ExchangeToCurrency(item.Exchange)
	return protocol.InstrumentDescriptor{
		Id:             item.Routing.ID(v1SourceID, item.Symbol),
		SourceId:       v1SourceID,
		Symbol:         item.Symbol,
		Name:           item.Description,
		InstrumentType: instrumentType,
		Exchange:       item.Exchange,
		MarketModelId:  v1ExchangeToMarketModel(item.Exchange),
		Currency:       &currency,
		ProviderRef:    protocol.ProviderRef(item.Routing.ProviderRef()),
		Capabilities:   caps,
	}
}

// v1Amplitude 计算振幅百分比；base 无效时返回 nil。
func v1Amplitude(base, high, low float64) *float64 {
	if base == 0 {
		return nil
	}
	amp := math.Round((high-low)/base*10000) / 100
	return &amp
}

// securityBarToV1KLine 将 A 股/指数 K 线映射为协议 Bar。
func securityBarToV1KLine(bar proto.SecurityBar) protocol.Bar {
	item := protocol.Bar{
		Timestamp: int(bar.DateTime.UnixMilli()),
		Open:      bar.Open,
		High:      bar.High,
		Low:       bar.Low,
		Close:     bar.Close,
	}
	volume, turnover, rate := bar.Vol, bar.Amount, bar.Turnover
	risePrice, riseRate := bar.RisePrice, bar.RiseRate
	item.Volume, item.Turnover, item.TurnoverRate = &volume, &turnover, &rate
	item.ChangeAmount, item.ChangePercent = &risePrice, &riseRate
	item.Amplitude = v1Amplitude(domain.SecurityBarPreClose(bar), bar.High, bar.Low)
	return item
}

// exKLineToV1KLine 将扩展行情 K 线映射为协议 Bar。
func exKLineToV1KLine(item proto.ExKLineItem) protocol.Bar {
	entry := protocol.Bar{
		Timestamp: int(item.DateTime.UnixMilli()),
		Open:      item.Open,
		High:      item.High,
		Low:       item.Low,
		Close:     item.Close,
	}
	volume, turnover := float64(item.Vol), item.Amount
	risePrice, riseRate := item.RisePrice, item.RiseRate
	entry.Volume, entry.Turnover = &volume, &turnover
	entry.ChangeAmount, entry.ChangePercent = &risePrice, &riseRate
	entry.Amplitude = v1Amplitude(domain.ExKLinePreClose(item), item.High, item.Low)
	return entry
}
