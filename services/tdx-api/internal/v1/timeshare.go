// V1 协议分时接口：委托 domain 的点构建与昨收解析，映射为 V1 序列。
package v1

import (
	"errors"
	"log"
	"math"
	"net/http"
	"time"

	"KlineChartQuantGo/services/tdx-api/internal/domain"
	"KlineChartQuantGo/services/tdx-api/internal/instrument"
	"github.com/363045841/KLineChartQuant/protocol/generated/go"
	"github.com/bensema/gotdx/proto"
	"github.com/gin-gonic/gin"
)

// v1MaxTimeShareRangeDays 限制单次多日分时请求，避免耗尽 GOTDX TCP 查询容量。
const v1MaxTimeShareRangeDays = 20

// v1ParseTradingDate 解析 YYYY-MM-DD 交易日为 YYYYMMDD 整数。
func v1ParseTradingDate(value string) (uint32, error) {
	t, err := time.ParseInLocation("2006-01-02", value, time.FixedZone("CST", 8*60*60))
	if err != nil {
		return 0, err
	}
	return uint32(t.Year()*10000 + int(t.Month())*100 + t.Day()), nil
}

// v1TradingDateTime 将 V1 交易日转换为 CST 日起点，供日线游标与分时日期复用。
func v1TradingDateTime(value string) (time.Time, error) {
	t, err := time.ParseInLocation("2006-01-02", value, time.FixedZone("CST", 8*60*60))
	if err != nil {
		return time.Time{}, err
	}
	return t, nil
}

// v1TimeShareItems 将领域分时点映射为协议生成的 TimeShareItem 列表。
func v1TimeShareItems(points []domain.TimeSharePoint) []protocol.TimeShareItem {
	items := make([]protocol.TimeShareItem, 0, len(points))
	for _, p := range points {
		item := protocol.TimeShareItem{
			Timestamp: int(p.At.UnixMilli()),
			Price:     p.Price,
			Average:   p.Avg,
		}
		if p.Volume != nil {
			volume := float64(*p.Volume)
			item.Volume = &volume
		}
		if p.Amount != nil {
			amount := float64(*p.Amount)
			item.Amount = &amount
		}
		items = append(items, item)
	}
	return items
}

// v1ValidPreClose 校验日线提供的昨收可作为分时百分比基准。
func v1ValidPreClose(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

// writeV1UpstreamError 记录上游细节并给客户端返回稳定错误。
func writeV1UpstreamError(c *gin.Context, err error) {
	log.Printf("timeshare query failed: request_id=%s error=%v", requestID(c), err)
	writeV1Error(c, http.StatusBadGateway, v1CodeUpstreamUnavailable, "upstream request failed")
}

// v1StockRangeDays 以截止交易日为上界取最近 days 根日线，日线天然跳过非交易日。
func v1StockRangeDays(fetch domain.Fetcher, market uint8, code, kind string, end time.Time, days int) ([]proto.SecurityBar, error) {
	before := end.AddDate(0, 0, 1)
	if domain.IsIndexKind(kind, market, code) {
		return domain.IndexKLineBefore(fetch, 4, market, code, days, &before)
	}
	return domain.StockKLineBefore(fetch, 4, market, code, 1, 0, days, &before)
}

// v1ExRangeDays 以截止交易日为上界取最近 days 根扩展行情日线。
func v1ExRangeDays(fetch domain.Fetcher, category uint8, code string, end time.Time, days int) ([]proto.ExKLineItem, error) {
	before := end.AddDate(0, 0, 1)
	return domain.ExKLineBefore(fetch, category, code, 4, 1, days, &before)
}

// handleV1TimeShareRange 拉取指定品种最近多个实际交易日的分时序列。
func handleV1TimeShareRange(fetch domain.Fetcher) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req protocol.TimeShareRangeRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			writeV1Error(c, http.StatusBadRequest, v1CodeInvalidRequest, "invalid JSON: "+err.Error())
			return
		}
		if req.SourceId != v1SourceID {
			writeV1Error(c, http.StatusNotFound, v1CodeInvalidRequest, "unknown sourceId "+req.SourceId)
			return
		}
		if req.Days > v1MaxTimeShareRangeDays {
			writeV1Error(c, http.StatusBadRequest, v1CodeInvalidRequest, "days must be between 1 and 20")
			return
		}
		end, err := v1TradingDateTime(req.EndTradingDate)
		if err != nil {
			writeV1Error(c, http.StatusBadRequest, v1CodeInvalidRequest, "invalid endTradingDate: "+err.Error())
			return
		}
		resolved, apiErr, status := resolveInstrument(req.InstrumentId, nil)
		if apiErr != nil {
			writeV1APIError(c, apiErr, status)
			return
		}
		days := make([]protocol.TimeShareSeries, 0, req.Days)
		if resolved.Routing.Kind == instrument.Ex {
			bars, err := v1ExRangeDays(fetch, resolved.Routing.Category, resolved.Symbol, end, req.Days)
			if err != nil {
				writeV1UpstreamError(c, err)
				return
			}
			for _, bar := range bars {
				preClose := domain.ExKLinePreClose(bar)
				if !v1ValidPreClose(preClose) {
					writeV1Error(c, http.StatusBadGateway, v1CodeInvalidResponse, "invalid historical preClose")
					return
				}
				date := uint32(bar.DateTime.Year()*10000 + int(bar.DateTime.Month())*100 + bar.DateTime.Day())
				points, err := domain.BuildExTimeSharePoints(
					domain.ExTimeShareRequest{Date: date, Category: resolved.Routing.Category, Code: resolved.Symbol},
					fetch.ExTick,
				)
				if err != nil {
					writeV1UpstreamError(c, err)
					return
				}
				days = append(days, protocol.TimeShareSeries{TradingDate: bar.DateTime.Format("2006-01-02"), PreClose: &preClose, Items: v1TimeShareItems(points)})
			}
		} else {
			kind := string(resolved.Routing.Kind)
			bars, err := v1StockRangeDays(fetch, resolved.Routing.Market, resolved.Symbol, kind, end, req.Days)
			if err != nil {
				writeV1UpstreamError(c, err)
				return
			}
			for _, bar := range bars {
				preClose := domain.SecurityBarPreClose(bar)
				if !v1ValidPreClose(preClose) {
					writeV1Error(c, http.StatusBadGateway, v1CodeInvalidResponse, "invalid historical preClose")
					return
				}
				date := uint32(bar.DateTime.Year()*10000 + int(bar.DateTime.Month())*100 + bar.DateTime.Day())
				points, err := domain.BuildStockTimeSharePoints(
					domain.StockTimeShareRequest{Date: date, Market: resolved.Routing.Market, Code: resolved.Symbol, Kind: kind},
					fetch.StockTick,
					fetch.OpeningTrade,
					time.Now,
				)
				if err != nil {
					writeV1UpstreamError(c, err)
					return
				}
				days = append(days, protocol.TimeShareSeries{TradingDate: bar.DateTime.Format("2006-01-02"), PreClose: &preClose, Items: v1TimeShareItems(points)})
			}
		}

		writeV1Data(c, http.StatusOK, protocol.TimeShareRangeData{
			Days:      days,
			OlderData: v1TimeShareRangeOlderData(len(days), req.Days),
		})
	}
}

// v1TimeShareRangeOlderData 声明历史日线不足请求天数时已到达可用历史边界。
func v1TimeShareRangeOlderData(returnedDays, requestedDays int) protocol.OlderDataStatus {
	if returnedDays < requestedDays {
		return protocol.OlderDataStatusExhausted
	}
	return protocol.OlderDataStatusUnknown
}

// handleV1Timeshare 拉取指定品种在单个交易日内的分时序列。
func handleV1Timeshare(fetch domain.Fetcher) gin.HandlerFunc {
	return func(c *gin.Context) {
		var req protocol.TimeShareRequest
		if err := c.ShouldBindJSON(&req); err != nil {
			writeV1Error(c, http.StatusBadRequest, v1CodeInvalidRequest, "invalid JSON: "+err.Error())
			return
		}
		if req.SourceId != v1SourceID {
			writeV1Error(c, http.StatusNotFound, v1CodeInvalidRequest, "unknown sourceId "+req.SourceId)
			return
		}
		date, err := v1ParseTradingDate(req.TradingDate)
		if err != nil {
			writeV1Error(c, http.StatusBadRequest, v1CodeInvalidRequest, "invalid tradingDate: "+err.Error())
			return
		}
		resolved, apiErr, status := resolveInstrument(req.InstrumentId, nil)
		if apiErr != nil {
			writeV1APIError(c, apiErr, status)
			return
		}

		var points []domain.TimeSharePoint
		var preClose float64
		switch resolved.Routing.Kind {
		case instrument.Ex:
			points, err = domain.BuildExTimeSharePoints(
				domain.ExTimeShareRequest{Date: date, Category: resolved.Routing.Category, Code: resolved.Symbol},
				fetch.ExTick,
			)
			if err != nil {
				if errors.Is(err, domain.ErrNoTimeShareData) {
					writeV1Error(c, http.StatusNotFound, v1CodeInstrumentNotFound, "no timeshare data for the date")
				} else {
					writeV1UpstreamError(c, err)
				}
				return
			}
			preClose, err = domain.ResolveExPreClose(
				resolved.Routing.Category, resolved.Symbol, date, domain.NewExPreCloseSource(fetch),
			)
			if err != nil {
				writeV1UpstreamError(c, err)
				return
			}
		default:
			stockReq := domain.StockTimeShareRequest{
				Date: date, Market: resolved.Routing.Market, Code: resolved.Symbol, Kind: string(resolved.Routing.Kind),
			}
			points, err = domain.BuildStockTimeSharePoints(stockReq, fetch.StockTick, fetch.OpeningTrade, time.Now)
			if err != nil {
				writeV1UpstreamError(c, err)
				return
			}
			isIndex := resolved.Routing.Kind == instrument.Index
			preClose, err = domain.ResolveStockPreClose(
				resolved.Routing.Market, resolved.Symbol, date,
				domain.NewStockPreCloseSource(fetch, resolved.Routing.Market, resolved.Symbol, isIndex),
			)
			if err != nil {
				writeV1UpstreamError(c, err)
				return
			}
		}

		writeV1Data(c, http.StatusOK, protocol.TimeShareSeries{
			TradingDate: req.TradingDate,
			PreClose:    &preClose,
			Items:       v1TimeShareItems(points),
		})
	}
}
