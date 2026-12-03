package monitor_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/LaoBan-ywcm/b-a/monitor"
)

// fixture 在 HTTP 边界提供行情并捕获实际发送的请求，不替换应用内部逻辑。
type fixture struct {
	server           *httptest.Server
	statePath        string
	onExchange       func()
	onTelegram       func()
	metadata         []map[string]string
	tickers          []map[string]string
	weeks            map[string][][]any
	serverTime       int64
	klineRequests    []string
	messages         []string
	failures         map[string]int
	telegramResponse string
	delayPath        string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{statePath: t.TempDir() + "/cooldowns.json", weeks: make(map[string][][]any), failures: make(map[string]int), serverTime: 1768176000000, telegramResponse: `{"ok":true,"result":{"message_id":1}}`}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == f.delayPath {
			select {
			case <-r.Context().Done():
			case <-time.After(200 * time.Millisecond):
			}
			return
		}
		if strings.HasPrefix(r.URL.Path, "/fapi/") && (r.Header.Get("Authorization") != "" || r.Header.Get("X-MBX-APIKEY") != "") {
			t.Error("公开行情不应携带账户凭证")
		}
		key := r.URL.Path
		if r.URL.Path == "/fapi/v1/klines" {
			key += "/" + r.URL.Query().Get("symbol")
		}
		if status := f.failures[key]; status != 0 {
			w.WriteHeader(status)
			io.WriteString(w, `{"description":"TEST_SECRET"}`)
			return
		}
		switch r.URL.Path {
		case "/fapi/v1/exchangeInfo":
			if f.onExchange != nil {
				f.onExchange()
			}
			metadata := f.metadata
			if metadata == nil {
				metadata = []map[string]string{}
			}
			json.NewEncoder(w).Encode(map[string]any{"symbols": metadata})
		case "/fapi/v1/ticker/24hr":
			tickers := f.tickers
			if tickers == nil {
				tickers = []map[string]string{}
			}
			json.NewEncoder(w).Encode(tickers)
		case "/fapi/v1/time":
			json.NewEncoder(w).Encode(map[string]int64{"serverTime": f.serverTime})
		case "/fapi/v1/klines":
			if r.URL.Query().Get("interval") != "1w" {
				t.Errorf("周线周期 = %s", r.URL.RawQuery)
			}
			symbol := r.URL.Query().Get("symbol")
			f.klineRequests = append(f.klineRequests, symbol)
			weeks := f.weeks[symbol]
			if weeks == nil {
				weeks = [][]any{}
			}
			json.NewEncoder(w).Encode(weeks)
		case "/botTEST_SECRET/sendMessage":
			var body struct {
				ChatID    string `json:"chat_id"`
				Text      string `json:"text"`
				ParseMode string `json:"parse_mode"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				t.Error(err)
			}
			if body.ChatID != "123456" {
				t.Errorf("chat_id = %q", body.ChatID)
			}
			if body.ParseMode != "HTML" {
				t.Errorf("parse_mode = %q", body.ParseMode)
			}
			f.messages = append(f.messages, body.Text)
			if f.onTelegram != nil {
				f.onTelegram()
			}
			io.WriteString(w, f.telegramResponse)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *fixture) add(symbol, day, open, last, weekOpen, weekClose string) {
	f.metadata = append(f.metadata, map[string]string{"symbol": symbol, "status": "TRADING", "contractType": "PERPETUAL", "quoteAsset": "USDT", "marginAsset": "USDT"})
	f.tickers = append(f.tickers, map[string]string{"symbol": symbol, "priceChangePercent": day, "openPrice": open, "lastPrice": last, "quoteVolume": "0"})
	f.weeks[symbol] = [][]any{{1766966400000, weekOpen, "100", "1", weekClose, "0", 1767571199999}, {1767571200000, "10", "100", "1", "50", "0", 1768175999999}, {1768176000000, "10", "100", "1", "100", "0", 1768780799999}}
}

// setClosedWeekClose 修改最近一根已收盘周线的收盘价（默认开盘价为 10）。
func (f *fixture) setClosedWeekClose(symbol, closePrice string) {
	f.weeks[symbol][1][4] = closePrice
}

func (f *fixture) config() monitor.Config {
	cfg := monitor.DefaultConfig()
	cfg.StatePath = f.statePath
	cfg.BinanceBaseURL = f.server.URL
	cfg.TelegramBaseURL = f.server.URL
	cfg.TelegramToken = "TEST_SECRET"
	cfg.TelegramChatID = "123456"
	return cfg
}

func (f *fixture) check(t *testing.T, cfg monitor.Config) (monitor.Result, error) {
	t.Helper()
	app, err := monitor.New(cfg, monitor.Options{Now: func() time.Time { return time.Date(2026, 1, 12, 1, 2, 3, 0, time.UTC) }, Logger: log.New(io.Discard, "", 0)})
	if err != nil {
		t.Fatal(err)
	}
	return app.Check(context.Background())
}

func TestCheckSendsVerifiableRisingAlert(t *testing.T) {
	f := newFixture(t)
	f.add("ALPHAUSDT", "125.5", "8", "18.04", "10", "12")
	result, err := f.check(t, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Sent) != 1 || len(f.messages) != 1 {
		t.Fatalf("上涨提醒结果 = %+v, 消息 = %v", result, f.messages)
	}
	if result.Sent[0].MatchReason != monitor.MatchBoth {
		t.Fatalf("同时满足时命中条件 = %q", result.Sent[0].MatchReason)
	}
	wantMsg := "🚀 <b>上涨提醒</b> · 01-12 01:02\n\n<b>#1</b> <code>ALPHAUSDT</code>（24h + 周线）\n24h <b>+125.50%</b> ｜ 上周 <b>+400.00%</b> ｜ 现价 <code>18.04</code>"
	if f.messages[0] != wantMsg {
		t.Errorf("上涨提醒正文不符：\ngot:\n%s\nwant:\n%s", f.messages[0], wantMsg)
	}
}

func TestCheckRanksTradingUSDTPerpetualsBeforeExclusion(t *testing.T) {
	f := newFixture(t)
	for _, item := range []struct{ symbol, day string }{{"ZUSDT", "150"}, {"BUSDT", "200"}, {"EXCLUDEDUSDT", "300"}, {"AUSDT", "200"}, {"HALTEDUSDT", "999"}, {"USDCONLY", "999"}, {"DELIVERYUSDT", "999"}, {"MARGINOTHER", "999"}} {
		f.add(item.symbol, item.day, "1", "3", "10", "12")
	}
	f.metadata[4]["status"] = "SETTLING"
	f.metadata[5]["quoteAsset"] = "USDC"
	f.metadata[6]["contractType"] = "CURRENT_QUARTER"
	f.metadata[7]["marginAsset"] = "USDC"
	cfg := f.config()
	cfg.TopN = 3
	cfg.Excluded = []string{"EXCLUDEDUSDT"}
	result, err := f.check(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Sent) != 2 {
		t.Fatalf("仅前 3 名中的未排除合约应通知，实际 %+v", result.Sent)
	}
	if result.Sent[0].Symbol != "AUSDT" || result.Sent[0].Rank != 2 || result.Sent[1].Symbol != "BUSDT" || result.Sent[1].Rank != 3 {
		t.Fatalf("涨幅排名/并列顺序不正确：%+v", result.Sent)
	}
}

func TestCheckUsesExactDailyAndClosedWeeklyThresholds(t *testing.T) {
	cases := []struct {
		name, day, week string
		want            int
		wantReason      monitor.MatchReason
	}{
		{"neither_daily_equal_week_below", "100", "11.999999999999999999", 0, ""},
		{"neither_daily_below_week_below", "99.999999999999999999", "11.999999999999999999", 0, ""},
		{"daily_above_week_below", "100.000000000000000001", "11.999999999999999999", 1, monitor.MatchDaily},
		{"daily_equal_week_equal", "100", "12", 1, monitor.MatchWeek},
		{"daily_below_week_above", "99.999999999999999999", "12.000000000000000001", 1, monitor.MatchWeek},
		{"daily_above_week_equal", "100.000000000000000001", "12", 1, monitor.MatchBoth},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.add("ALPHAUSDT", tc.day, "10", "21", "10", tc.week)
			f.setClosedWeekClose("ALPHAUSDT", tc.week)
			result, err := f.check(t, f.config())
			if err != nil {
				t.Fatal(err)
			}
			if len(result.Sent) != tc.want || len(result.Alerts) != tc.want {
				t.Fatalf("发送 %d 条，期望 %d；%+v", len(result.Sent), tc.want, result)
			}
			if tc.want == 1 {
				if result.Sent[0].MatchReason != tc.wantReason {
					t.Fatalf("命中条件 = %q，期望 %q", result.Sent[0].MatchReason, tc.wantReason)
				}
				wantLabel := map[monitor.MatchReason]string{
					monitor.MatchDaily: "（24h 涨幅）",
					monitor.MatchWeek:  "（已收盘周线）",
					monitor.MatchBoth:  "（24h + 周线）",
				}[tc.wantReason]
				if !strings.Contains(f.messages[0], wantLabel) {
					t.Fatalf("通知缺少命中条件标签 %q：%s", wantLabel, f.messages[0])
				}
			}
		})
	}
}

func TestCheckSkipsInvalidMarketDataWithDiagnostics(t *testing.T) {
	cases := []struct {
		name   string
		change func(*fixture)
	}{
		{"missing_daily", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "" }},
		{"invalid_daily", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "NaN" }},
		{"fraction_is_not_decimal", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "201/1" }},
		{"zero_reference", func(f *fixture) { f.tickers[0]["openPrice"] = "0" }},
		{"negative_last", func(f *fixture) { f.tickers[0]["lastPrice"] = "-1" }},
		{"missing_last", func(f *fixture) { delete(f.tickers[0], "lastPrice") }},
		{"invalid_week_open", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "50"; f.weeks["ALPHAUSDT"][1][1] = "oops" }},
		{"zero_week_close", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "50"; f.setClosedWeekClose("ALPHAUSDT", "0") }},
		{"no_closed_week", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "50"; f.weeks["ALPHAUSDT"] = f.weeks["ALPHAUSDT"][2:] }},
		{"no_week", func(f *fixture) { f.tickers[0]["priceChangePercent"] = "50"; f.weeks["ALPHAUSDT"] = nil }},
		{"malformed_week", func(f *fixture) {
			f.tickers[0]["priceChangePercent"] = "50"
			f.weeks["ALPHAUSDT"] = [][]any{{1767571200000, "10"}}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.add("ALPHAUSDT", "201", "10", "30.1", "10", "12")
			tc.change(f)
			var logs strings.Builder
			app, err := monitor.New(f.config(), monitor.Options{Logger: log.New(&logs, "", 0)})
			if err != nil {
				t.Fatal(err)
			}
			result, err := app.Check(context.Background())
			normal := tc.name == "no_closed_week" || tc.name == "no_week"
			if normal && err != nil {
				t.Fatalf("无历史周线属于完整检查：%v", err)
			}
			if !normal && (err == nil || len(result.MarketFailures) != 1) {
				t.Fatalf("无效数据必须保留失败分类：%+v %v", result, err)
			}
			if len(result.Sent) != 0 || len(f.messages) != 0 {
				t.Fatalf("无效数据触发了上涨提醒：%+v", result)
			}
			if len(result.Diagnostics) == 0 || !strings.Contains(logs.String(), "ALPHAUSDT") {
				t.Fatalf("缺少诊断：%+v，日志 %q", result, logs.String())
			}
		})
	}
}

func TestCheckReportsPartialMarketFailureAndStillNotifiesOtherContracts(t *testing.T) {
	f := newFixture(t)
	f.add("FAILEDUSDT", "300", "1", "4", "10", "12")
	f.add("GOODUSDT", "200", "1", "3", "10", "12")
	f.add("LOWFAILUSDT", "50", "1", "1.5", "10", "12")
	f.failures["/fapi/v1/klines/FAILEDUSDT"] = http.StatusServiceUnavailable
	f.failures["/fapi/v1/klines/LOWFAILUSDT"] = http.StatusServiceUnavailable
	result, err := f.check(t, f.config())
	if err == nil || !strings.Contains(err.Error(), "FAILEDUSDT") || !strings.Contains(err.Error(), "LOWFAILUSDT") {
		t.Fatalf("应报告候选周线请求失败：%v", err)
	}
	if len(result.Sent) != 2 || result.Sent[0].Symbol != "FAILEDUSDT" || result.Sent[0].WeekStatus != monitor.WeekFailed || result.Sent[1].Symbol != "GOODUSDT" || result.Sent[1].WeekStatus != monitor.WeekAvailable {
		t.Fatalf("仅 24 小时涨幅达标的失败合约应降级通知、健康合约应完整通知、24 小时涨幅未达标的失败合约不误报：%+v", result)
	}
	if len(result.Diagnostics) < 2 {
		t.Fatalf("缺少失败诊断：%+v", result)
	}
}

func TestNewRejectsInvalidConfigurationWithoutExposingToken(t *testing.T) {
	cases := []struct {
		name   string
		change func(*monitor.Config)
	}{
		{"no_token", func(c *monitor.Config) { c.TelegramToken = "" }},
		{"unsafe_token", func(c *monitor.Config) { c.TelegramToken = "TEST_SECRET/?" }},
		{"no_chat", func(c *monitor.Config) { c.TelegramChatID = "" }},
		{"group_not_private", func(c *monitor.Config) { c.TelegramChatID = "-123" }},
		{"zero_top", func(c *monitor.Config) { c.TopN = 0 }},
		{"negative_top", func(c *monitor.Config) { c.TopN = -1 }},
		{"bad_day", func(c *monitor.Config) { c.DayThreshold = "NaN" }},
		{"bad_week", func(c *monitor.Config) { c.WeekThreshold = "1/2" }},
		{"negative_threshold", func(c *monitor.Config) { c.DayThreshold = "-1" }},
		{"zero_interval", func(c *monitor.Config) { c.CheckInterval = 0 }},
		{"negative_interval", func(c *monitor.Config) { c.CheckInterval = -time.Second }},
		{"zero_cooldown", func(c *monitor.Config) { c.Cooldown = 0 }},
		{"negative_cooldown", func(c *monitor.Config) { c.Cooldown = -time.Second }},
		{"no_state_path", func(c *monitor.Config) { c.StatePath = " " }},
		{"no_timeout", func(c *monitor.Config) { c.HTTPTimeout = 0 }},
		{"invalid_url", func(c *monitor.Config) { c.BinanceBaseURL = ":bad" }},
		{"url_has_secret", func(c *monitor.Config) { c.TelegramBaseURL = "https://user:TEST_SECRET@example.test" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := monitor.DefaultConfig()
			cfg.TelegramToken = "TEST_SECRET"
			cfg.TelegramChatID = "123456"
			tc.change(&cfg)
			_, err := monitor.New(cfg, monitor.Options{})
			if err == nil {
				t.Fatal("非法配置未失败")
			}
			if strings.Contains(err.Error(), "TEST_SECRET") {
				t.Fatalf("错误泄露凭证：%v", err)
			}
		})
	}
}

func TestCheckRequiresValidExchangeTime(t *testing.T) {
	f := newFixture(t)
	f.add("ALPHAUSDT", "201", "1", "3", "10", "12")
	f.serverTime = 0
	result, err := f.check(t, f.config())
	if err == nil || len(result.Sent) != 0 {
		t.Fatalf("缺失交易所时间不可当作成功检查：%+v %v", result, err)
	}
}

func TestCheckSelectsNewestClosedWeekAtExchangeTimeBoundary(t *testing.T) {
	for _, tc := range []struct {
		at   int64
		want int
	}{{1768780799999, 1}, {1768780800000, 0}} {
		f := newFixture(t)
		// 24 小时涨幅低于门槛，是否触发完全取决于交易所时间边界选中的最近已收盘周线。
		f.add("ALPHAUSDT", "50", "1", "1.5", "10", "12")
		// 最新一周低于门槛；只有其收盘时间严格早于交易所时间时才替代上一根已收盘周线。
		f.weeks["ALPHAUSDT"][2][4] = "11"
		f.weeks["ALPHAUSDT"] = [][]any{f.weeks["ALPHAUSDT"][2], f.weeks["ALPHAUSDT"][0], f.weeks["ALPHAUSDT"][1]}
		f.serverTime = tc.at
		result, err := f.check(t, f.config())
		if err != nil {
			t.Fatal(err)
		}
		if len(result.Alerts) != tc.want || len(result.Sent) != tc.want {
			t.Fatalf("交易所时间 %d：结果 %+v", tc.at, result)
		}
	}
}

func TestCheckReportsTelegramRejectionAndNeverLeaksToken(t *testing.T) {
	for _, name := range []string{"http_error", "ok_false", "invalid_json", "timeout", "transport_error"} {
		t.Run(name, func(t *testing.T) {
			f := newFixture(t)
			f.add("ALPHAUSDT", "201", "1", "3", "10", "12")
			cfg := f.config()
			switch name {
			case "http_error":
				f.failures["/botTEST_SECRET/sendMessage"] = 401
			case "ok_false":
				f.telegramResponse = `{"ok":false,"description":"https://api.telegram.org/botTEST_SECRET/sendMessage"}`
			case "invalid_json":
				f.telegramResponse = `TEST_SECRET`
			case "timeout":
				f.delayPath = "/botTEST_SECRET/sendMessage"
				cfg.HTTPTimeout = 20 * time.Millisecond
			case "transport_error":
				cfg.TelegramBaseURL = "http://127.0.0.1:1"
			}
			var logs strings.Builder
			app, err := monitor.New(cfg, monitor.Options{Logger: log.New(&logs, "", 0)})
			if err != nil {
				t.Fatal(err)
			}
			result, err := app.Check(context.Background())
			if err == nil || len(result.Sent) != 0 || len(result.Alerts) != 1 {
				t.Fatalf("未确认成功不得计入 Sent：%+v %v", result, err)
			}
			var failure *monitor.CheckError
			if !errors.As(err, &failure) || failure.Service != "Telegram" {
				t.Fatalf("应区分通知失败：%v", err)
			}
			if strings.Contains(err.Error()+logs.String(), "TEST_SECRET") {
				t.Fatalf("凭证泄露：%v 日志 %s", err, logs.String())
			}
		})
	}
}

func TestCheckDefaultTopTenAndConfiguredThresholds(t *testing.T) {
	f := newFixture(t)
	for _, symbol := range []string{"KUSDT", "JUSDT", "IUSDT", "HUSDT", "GUSDT", "FUSDT", "EUSDT", "DUSDT", "CUSDT", "BUSDT", "AUSDT"} {
		f.add(symbol, "101", "1", "2.01", "10", "12")
	}
	cfg := f.config()
	cfg.Excluded = []string{"AUSDT"}
	result, err := f.check(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Sent) != 9 || result.Sent[8].Symbol != "JUSDT" || result.Sent[8].Rank != 10 {
		t.Fatalf("默认排名前 10，排除后不递补：%+v", result.Sent)
	}
	cfg.TopN = 1
	cfg.Excluded = nil
	cfg.DayThreshold = "101"
	cfg.WeekThreshold = "400.01"
	result, err = f.check(t, cfg)
	if err != nil || len(result.Sent) != 0 {
		t.Fatalf("自定义 24 小时涨幅与已收盘周线涨幅阈值均未达标时不应通知：%+v %v", result, err)
	}
	cfg.StatePath = t.TempDir() + "/daily_only.json"
	cfg.DayThreshold = "100.9"
	cfg.WeekThreshold = "400.01"
	result, err = f.check(t, cfg)
	if err != nil || len(result.Sent) != 1 || result.Sent[0].MatchReason != monitor.MatchDaily {
		t.Fatalf("自定义 24 小时涨幅阈值达标应触发：%+v %v", result, err)
	}
	cfg.StatePath = t.TempDir() + "/week_only.json"
	cfg.DayThreshold = "101"
	cfg.WeekThreshold = "400"
	result, err = f.check(t, cfg)
	if err != nil || len(result.Sent) != 1 || result.Sent[0].MatchReason != monitor.MatchWeek {
		t.Fatalf("自定义周线阈值达标应触发：%+v %v", result, err)
	}
	cfg.StatePath = t.TempDir() + "/both.json"
	cfg.DayThreshold = "100.9"
	cfg.WeekThreshold = "400"
	result, err = f.check(t, cfg)
	if err != nil || len(result.Sent) != 1 || result.Sent[0].MatchReason != monitor.MatchBoth {
		t.Fatalf("自定义门槛双达标应触发：%+v %v", result, err)
	}
}

func TestCheckTriggersOnDailyGainOnlyAndShowsMatchReason(t *testing.T) {
	f := newFixture(t)
	f.add("DAILYUSDT", "125.5", "8", "18.04", "10", "12")
	// 最近一根已收盘周线收跌 -10%，低于默认 20% 门槛，但 24 小时涨幅超过 100%。
	f.setClosedWeekClose("DAILYUSDT", "9")
	result, err := f.check(t, f.config())
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Sent) != 1 || len(f.messages) != 1 {
		t.Fatalf("仅 24 小时涨幅达标应触发上涨提醒：result=%+v messages=%v", result, f.messages)
	}
	wantMsg := "🚀 <b>上涨提醒</b> · 01-12 01:02\n\n<b>#1</b> <code>DAILYUSDT</code>（24h 涨幅）\n24h <b>+125.50%</b> ｜ 上周 -10.00% ｜ 现价 <code>18.04</code>"
	if f.messages[0] != wantMsg {
		t.Errorf("仅 24 小时涨幅达标提醒正文不符：\ngot:\n%s\nwant:\n%s", f.messages[0], wantMsg)
	}
}

func TestCheckTriggersOnClosedWeeklyGainOnlyIncludingLowAndNegativeDaily(t *testing.T) {
	f := newFixture(t)
	// TopN=4 内包含：排除合约、低 24 小时涨幅但已收盘周线涨幅达标、均不达标、负 24 小时涨幅但已收盘周线涨幅达标；第 5 名在榜外即便已收盘周线涨幅达标也不触发且不采周线。
	f.add("EXCLUDEDUSDT", "50", "10", "15", "10", "12")
	f.add("LOWDAYUSDT", "5.5", "10", "10.55", "10", "12")
	f.setClosedWeekClose("LOWDAYUSDT", "12.5") // +25%
	f.add("NEITHERUSDT", "1", "10", "10.1", "10", "12")
	f.setClosedWeekClose("NEITHERUSDT", "11.5") // +15%
	f.add("NEGDAYUSDT", "-3.25", "10", "9.675", "10", "12")
	f.setClosedWeekClose("NEGDAYUSDT", "12") // +20%
	f.add("OUTSIDEUSDT", "-10", "10", "9", "10", "12")
	f.setClosedWeekClose("OUTSIDEUSDT", "50") // +400%，但排名第 5

	cfg := f.config()
	cfg.TopN = 4
	cfg.Excluded = []string{"EXCLUDEDUSDT"}
	result, err := f.check(t, cfg)
	if err != nil {
		t.Fatal(err)
	}
	wantKlines := []string{"LOWDAYUSDT", "NEITHERUSDT", "NEGDAYUSDT"}
	if strings.Join(f.klineRequests, ",") != strings.Join(wantKlines, ",") {
		t.Fatalf("应仅对前 N 内未排除且价格有效的合约采集周线：got=%v want=%v", f.klineRequests, wantKlines)
	}
	if len(result.Sent) != 2 || len(f.messages) != 1 {
		t.Fatalf("低或负 24 小时涨幅但已收盘周线涨幅达标的合约应触发并合并发送：result=%+v messages=%v", result, f.messages)
	}
	if result.Sent[0].Symbol != "LOWDAYUSDT" || result.Sent[0].Rank != 2 || result.Sent[0].MatchReason != monitor.MatchWeek {
		t.Fatalf("第 1 条结果不正确：%+v", result.Sent[0])
	}
	if result.Sent[1].Symbol != "NEGDAYUSDT" || result.Sent[1].Rank != 4 || result.Sent[1].MatchReason != monitor.MatchWeek {
		t.Fatalf("第 2 条结果不正确：%+v", result.Sent[1])
	}
	msg := f.messages[0]
	for _, want := range []string{
		"🚀 <b>上涨提醒</b> · 01-12 01:02",
		"<b>#2</b> <code>LOWDAYUSDT</code>（已收盘周线）\n24h +5.50% ｜ 上周 <b>+25.00%</b> ｜ 现价 <code>10.55</code>",
		"<b>#4</b> <code>NEGDAYUSDT</code>（已收盘周线）\n24h -3.25% ｜ 上周 <b>+20.00%</b> ｜ 现价 <code>9.675</code>",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("通知正文缺少 %q：%s", want, msg)
		}
	}
	for _, forbidden := range []string{"EXCLUDEDUSDT", "NEITHERUSDT", "OUTSIDEUSDT"} {
		if strings.Contains(msg, forbidden) {
			t.Errorf("不应通知 %s：%s", forbidden, msg)
		}
	}
}

func TestCheckHandlesMissingClosedWeekByDailyMatch(t *testing.T) {
	for _, tc := range []struct {
		name      string
		clearWeek func(*fixture, string)
	}{
		{"only_unclosed_week", func(f *fixture, symbol string) { f.weeks[symbol] = f.weeks[symbol][2:] }},
		{"empty_weeks", func(f *fixture, symbol string) { f.weeks[symbol] = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.add("NEWDAILYUSDT", "125.5", "8", "18.04", "10", "12")
			f.add("NEWLOWUSDT", "50", "10", "15", "10", "12")
			tc.clearWeek(f, "NEWDAILYUSDT")
			tc.clearWeek(f, "NEWLOWUSDT")

			var logs strings.Builder
			app, err := monitor.New(f.config(), monitor.Options{
				Now:    func() time.Time { return time.Date(2026, 1, 12, 1, 2, 3, 0, time.UTC) },
				Logger: log.New(&logs, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			result, err := app.Check(context.Background())
			if err != nil {
				t.Fatalf("无已收盘周线不应计为行情故障：%v", err)
			}
			if result.MarketStatus != monitor.MarketComplete || len(result.MarketFailures) != 0 {
				t.Fatalf("无已收盘周线应保持行情完整且无故障：%+v", result)
			}
			if len(result.Alerts) != 1 || len(result.Sent) != 1 || len(f.messages) != 1 {
				t.Fatalf("仅 24 小时涨幅达标的新合约应降级发送提醒：result=%+v messages=%v", result, f.messages)
			}
			sent := result.Sent[0]
			if sent.Symbol != "NEWDAILYUSDT" || sent.MatchReason != monitor.MatchDaily || sent.WeekStatus != monitor.WeekMissing {
				t.Fatalf("降级提醒元数据不正确：%+v", sent)
			}
			wantMsg := "🚀 <b>上涨提醒</b> · 01-12 01:02\n\n<b>#1</b> <code>NEWDAILYUSDT</code>（24h 涨幅）\n24h <b>+125.50%</b> ｜ 上周 无已收盘周线 ｜ 现价 <code>18.04</code>"
			if f.messages[0] != wantMsg {
				t.Errorf("无已收盘周线降级提醒正文不符：\ngot:\n%s\nwant:\n%s", f.messages[0], wantMsg)
			}
			if strings.Contains(f.messages[0], "NEWLOWUSDT") {
				t.Errorf("24 小时涨幅未达标且无已收盘周线的合约不应触发提醒：%s", f.messages[0])
			}
			for _, symbol := range []string{"NEWDAILYUSDT", "NEWLOWUSDT"} {
				if !strings.Contains(logs.String(), symbol) {
					t.Errorf("缺少 %s 的诊断日志：%q", symbol, logs.String())
				}
			}
			if len(result.Diagnostics) != 2 {
				t.Fatalf("应为两个无已收盘周线合约记录诊断：%+v", result.Diagnostics)
			}
		})
	}
}

func TestCheckDegradesDailyMatchedAlertOnWeeklyFailure(t *testing.T) {
	cases := []struct {
		name   string
		setup  func(*fixture, *monitor.Config)
		lowDay bool
	}{
		{"http_503", func(f *fixture, _ *monitor.Config) { f.failures["/fapi/v1/klines/ALPHAUSDT"] = http.StatusServiceUnavailable }, false},
		{"timeout", func(f *fixture, cfg *monitor.Config) { f.delayPath = "/fapi/v1/klines"; cfg.HTTPTimeout = 20 * time.Millisecond }, false},
		{"malformed_structure", func(f *fixture, _ *monitor.Config) { f.weeks["ALPHAUSDT"] = [][]any{{1767571200000, "10"}} }, false},
		{"invalid_week_time", func(f *fixture, _ *monitor.Config) { f.weeks["ALPHAUSDT"][1][6] = int64(1767571199999) }, false},
		{"invalid_week_open", func(f *fixture, _ *monitor.Config) { f.weeks["ALPHAUSDT"][1][1] = "oops" }, false},
		{"zero_week_close", func(f *fixture, _ *monitor.Config) { f.setClosedWeekClose("ALPHAUSDT", "0") }, false},
		{"low_daily_http_503", func(f *fixture, _ *monitor.Config) {
			f.tickers[0]["priceChangePercent"] = "50"
			f.failures["/fapi/v1/klines/ALPHAUSDT"] = http.StatusServiceUnavailable
		}, true},
		{"low_daily_malformed", func(f *fixture, _ *monitor.Config) {
			f.tickers[0]["priceChangePercent"] = "50"
			f.weeks["ALPHAUSDT"] = [][]any{{1767571200000, "10"}}
		}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			f.add("ALPHAUSDT", "201", "10", "30.1", "10", "12")
			cfg := f.config()
			tc.setup(f, &cfg)

			app, err := monitor.New(cfg, monitor.Options{
				Now:    func() time.Time { return time.Date(2026, 1, 12, 1, 2, 3, 0, time.UTC) },
				Wait:   func(context.Context, time.Duration) error { return nil },
				Logger: log.New(io.Discard, "", 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			result, err := app.Check(context.Background())
			if err == nil || result.MarketStatus != monitor.MarketPartial || len(result.MarketFailures) != 1 || result.MarketFailures[0].Symbol != "ALPHAUSDT" || result.MarketFailures[0].Global {
				t.Fatalf("周线失败必须保留局部行情故障：result=%+v err=%v", result, err)
			}
			if tc.lowDay {
				if len(result.Alerts) != 0 || len(result.Sent) != 0 || len(f.messages) != 0 {
					t.Fatalf("24 小时涨幅未达标且周线失败不得误发上涨提醒：result=%+v messages=%v", result, f.messages)
				}
				return
			}
			if len(result.Alerts) != 1 || len(result.Sent) != 1 || len(f.messages) != 1 {
				t.Fatalf("仅 24 小时涨幅达标且周线失败应降级发送提醒：result=%+v messages=%v", result, f.messages)
			}
			sent := result.Sent[0]
			if sent.Symbol != "ALPHAUSDT" || sent.MatchReason != monitor.MatchDaily || sent.WeekStatus != monitor.WeekFailed {
				t.Fatalf("降级提醒元数据不正确：%+v", sent)
			}
			wantMsg := "🚀 <b>上涨提醒</b> · 01-12 01:02\n\n<b>#1</b> <code>ALPHAUSDT</code>（24h 涨幅）\n24h <b>+201.00%</b> ｜ 上周 获取失败 ｜ 现价 <code>30.1</code>"
			if f.messages[0] != wantMsg {
				t.Errorf("周线失败降级提醒正文不符：\ngot:\n%s\nwant:\n%s", f.messages[0], wantMsg)
			}
		})
	}
}
